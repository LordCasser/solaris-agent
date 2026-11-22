//! Process-local observations of one exact dispatched attempt; Journal ownership stays in Session.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};

const FIELDS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];
/// 预览只折叠这两类已知 kind;其余 kind 按 invalid-stream 失败。
const DELTA_KINDS: [&str; 2] = ["text", "reasoning"];

/// Session 的本地预览唤醒。折叠成功后由调用方在**释放 observation 锁之后**
/// 调用:observation 锁不得反向取得 state 锁,唤醒内部只作非阻塞通知。
pub(crate) type Notify = Arc<dyn Fn() + Send + Sync>;

pub(crate) struct Observation {
    usage: Map<String, Value>,
    final_fields: BTreeSet<String>,
    pub(crate) started: bool,
    pub(crate) draining: bool,
    pub(crate) active: bool,
    pub(crate) frozen: bool,
    interrupted_tx: tokio::sync::watch::Sender<bool>,
    deadline_tx: tokio::sync::watch::Sender<Option<String>>,
    /// 预览归属的 `(requestRef, attempt)`;`bind_preview` 之前为空。
    identity: Option<(String, u64)>,
    /// 折叠出的真实草稿块;首个 delta 之前为空。
    blocks: Option<Vec<Value>>,
    /// attempt 内从 1 起的已接受 chunk 序号。
    sequence: u64,
    /// 最近一次接受的 chunk,即一次本地唤醒携带的载荷。
    last: Option<Value>,
    /// 保留资格:conversation answer 的草稿保留到同 ref 消息提交。
    pub(crate) retained: bool,
    /// 已丢弃的句柄不再折叠也不再投影,迟到流不能复活它。
    pub(crate) discarded: bool,
    /// 归属 Session 的本地唤醒;不回调用户,不是第二条总线。
    notify: Option<Notify>,
}

impl Default for Observation {
    fn default() -> Self {
        Self {
            usage: Map::new(),
            final_fields: BTreeSet::new(),
            started: false,
            draining: false,
            active: false,
            frozen: false,
            interrupted_tx: tokio::sync::watch::channel(false).0,
            deadline_tx: tokio::sync::watch::channel(None).0,
            identity: None,
            blocks: None,
            sequence: 0,
            last: None,
            retained: false,
            discarded: false,
            notify: None,
        }
    }
}

pub(crate) type Observations = Arc<Mutex<Observation>>;

pub(crate) fn lock(observations: &Observations) -> MutexGuard<'_, Observation> {
    observations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Observation {
    /// Validate a whole protocol observation before adopting any part of it.
    pub(crate) fn observe(&mut self, event: &Value) -> Result<()> {
        if self.frozen || (self.started && !self.active && !self.draining) {
            return Ok(());
        }
        let invalid = || Error::model("invalid-stream", false);
        let mut reported = Map::new();
        if let Some(usage) = event.get("usage") {
            let usage = usage.as_object().ok_or_else(invalid)?;
            for (field, value) in usage {
                if !FIELDS.contains(&field.as_str()) {
                    return Err(invalid());
                }
                let number = value.as_f64().ok_or_else(invalid)?;
                if !number.is_finite()
                    || number < 0.0
                    || number > 9_007_199_254_740_991.0
                    || number.fract() != 0.0
                {
                    return Err(invalid());
                }
                reported.insert(field.clone(), json!(number as u64));
            }
        }
        let mut confirmed = BTreeSet::new();
        if let Some(fields) = event.get("finalFields") {
            for field in fields.as_array().ok_or_else(invalid)? {
                let field = field.as_str().ok_or_else(invalid)?;
                if !reported.contains_key(field) {
                    return Err(invalid());
                }
                confirmed.insert(field.to_owned());
            }
        }
        self.usage.extend(reported);
        self.final_fields.extend(confirmed);
        Ok(())
    }

    pub(crate) fn merge_into(&self, attempt: &mut Value) {
        if self.usage.is_empty() {
            return;
        }
        let usage = attempt
            .as_object_mut()
            .expect("attempt object")
            .entry("usage")
            .or_insert_with(|| json!({}));
        let usage = usage.as_object_mut().expect("attempt usage object");
        usage.extend(self.usage.clone());
        let mut fields = self.final_fields.clone();
        if let Some(existing) = attempt["finalFields"].as_array() {
            fields.extend(existing.iter().filter_map(Value::as_str).map(str::to_owned));
        }
        if !fields.is_empty() {
            attempt["finalFields"] = json!(fields);
        }
    }

    /// Attach the Session identity and its local wakeup to this handle.
    pub(crate) fn bind_preview(&mut self, reference: &str, number: u64, notify: Option<Notify>) {
        self.identity = Some((reference.to_owned(), number));
        self.notify = notify;
    }

    /// The accumulated draft blocks, or `None` before the first delta.
    ///
    /// 已丢弃的句柄返回 `None`;保留资格(sealed/retained)不影响纯投影的
    /// 运行摘要,保留窗口由持有注册表自行决定。
    pub(crate) fn preview(&self) -> Option<&[Value]> {
        if self.discarded {
            return None;
        }
        self.blocks.as_deref().filter(|blocks| !blocks.is_empty())
    }

    /// The last accepted chunk, the payload one local wakeup carries.
    pub(crate) fn last_delta(&self) -> Option<Value> {
        self.last.clone()
    }

    /// Drop the draft; a discarded handle never folds or shows again.
    pub(crate) fn discard(&mut self) {
        self.discarded = true;
        self.retained = false;
        self.blocks = None;
        self.last = None;
    }

    /// 标记本次采样已在本进程实际启动;同一句柄只允许启动一次。
    pub(crate) fn start(&mut self, deadline: Option<&str>) -> bool {
        if self.started || self.frozen {
            return false;
        }
        self.started = true;
        self.active = true;
        if let Some(deadline) = deadline {
            self.set_earlier_deadline(deadline);
        }
        true
    }

    /// 在生效批落盘时撤下业务输出与预览;排空阶段独立 usage 事件仍可记账。
    pub(crate) fn invalidate(&mut self) {
        self.draining = true;
        self.active = false;
        self.discard();
    }

    /// 落盘成功后通知该单次采样取消,不影响整轮或子对话的共享取消信号。
    pub(crate) fn interrupt(&self) {
        let _ = self.interrupted_tx.send(true);
    }

    pub(crate) fn subscribe_interrupt(&self) -> tokio::sync::watch::Receiver<bool> {
        self.interrupted_tx.subscribe()
    }

    pub(crate) fn subscribe_deadline(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.deadline_tx.subscribe()
    }

    /// 将已纳入输入收紧的绝对期限传播给仍在运行的采样。
    pub(crate) fn tighten_deadline(&self, deadline_at: &str) {
        if !self.active || self.frozen {
            return;
        }
        self.set_earlier_deadline(deadline_at);
    }

    fn set_earlier_deadline(&self, deadline_at: &str) {
        self.deadline_tx.send_modify(|current| {
            let replace = match current.as_deref() {
                None => true,
                Some(existing) => {
                    crate::util::epoch_ms(deadline_at) < crate::util::epoch_ms(existing)
                }
            };
            if replace {
                *current = Some(deadline_at.to_owned());
            }
        });
    }

    /// Fold one protocol chunk into the preview; invalid fields fail the stream.
    ///
    /// 成功折叠时返回唤醒回调:调用方必须在**释放 observation 锁之后**调用它。
    /// 已封存或已丢弃的句柄忽略迟到事件,既不折叠也不唤醒——迟到流不能改写
    /// 冻结计量,也不能复活已丢弃的草稿。缺 blockIndex 时只合并连续同 kind
    /// 块,切换 kind 开新块;显式 blockIndex 只续写最后一块,更早块、kind 不符
    /// 与空洞都按 invalid-stream 失败;合并从不跨 attempt,因为每次尝试绑定
    /// 自己的句柄。
    pub(crate) fn observe_delta(&mut self, event: &Value) -> Result<Option<Notify>> {
        if self.frozen || self.discarded {
            return Ok(None);
        }
        let invalid = || Error::model("invalid-stream", false);
        let kind = event["kind"].as_str().ok_or_else(invalid)?;
        if !DELTA_KINDS.contains(&kind) {
            return Err(invalid());
        }
        let text = event["text"]
            .as_str()
            .filter(|text| !text.is_empty())
            .ok_or_else(invalid)?;
        let blocks = self.blocks.get_or_insert_with(Vec::new);
        let index = match event.get("blockIndex") {
            None | Some(Value::Null) => {
                // 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块。
                match blocks.last().and_then(|block| block["type"].as_str()) {
                    Some(previous) if previous == kind => blocks.len() - 1,
                    _ => blocks.len(),
                }
            }
            Some(index) => {
                usize::try_from(index.as_u64().ok_or_else(invalid)?).map_err(|_| invalid())?
            }
        };
        if index == blocks.len() {
            blocks.push(json!({"type": kind, "text": text}));
        } else if index == blocks.len() - 1 && blocks[index]["type"].as_str() == Some(kind) {
            let existing = blocks[index]["text"].as_str().unwrap_or_default();
            blocks[index] = json!({"type": kind, "text": format!("{existing}{text}")});
        } else {
            return Err(invalid());
        }
        self.sequence += 1;
        let (reference, number) = self.identity.clone().unwrap_or_else(|| (String::new(), 0));
        // opaque 字段不展示:载荷只携带块身份与序号六字段。
        self.last = Some(json!({
            "requestRef": if reference.is_empty() { Value::Null } else { json!(reference) },
            "attempt": if number == 0 { Value::Null } else { json!(number) },
            "kind": kind,
            "blockIndex": index,
            "text": text,
            "sequence": self.sequence,
        }));
        Ok(self.notify.clone())
    }
}

/// The model future owns only local dispatch liveness; dropping it never writes Journal.
pub(crate) struct DispatchGuard(pub(crate) Observations);

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        lock(&self.0).active = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{SessionKind, SessionState, change};
    use crate::storage::Journal;

    #[test]
    fn missing_block_index_merges_runs_and_invalid_fields_fail_the_stream() {
        let mut observation = Observation::default();
        let wakeups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&wakeups);
        observation.bind_preview(
            "req",
            1,
            Some(Arc::new(move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })),
        );
        let delta = |kind: &str, text: &str, index: Option<u64>| {
            let mut event = json!({"type": "delta", "kind": kind, "text": text});
            if let Some(index) = index {
                event["blockIndex"] = json!(index);
            }
            event
        };
        // 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块;唤醒回调由
        // 调用方在释放 observation 锁之后调用。
        let fold = |observation: &mut Observation, event: &Value| {
            if let Some(notify) = observation.observe_delta(event).unwrap() {
                notify();
            }
        };
        fold(&mut observation, &delta("text", "a", None));
        fold(&mut observation, &delta("text", "b", None));
        fold(&mut observation, &delta("reasoning", "r", None));
        fold(&mut observation, &delta("text", "c", None));
        assert_eq!(
            observation.preview().unwrap(),
            [
                json!({"type": "text", "text": "ab"}),
                json!({"type": "reasoning", "text": "r"}),
                json!({"type": "text", "text": "c"}),
            ]
        );
        assert_eq!(wakeups.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert_eq!(
            observation.last_delta().unwrap(),
            json!({"requestRef": "req", "attempt": 1, "kind": "text",
                   "blockIndex": 2, "text": "c", "sequence": 4})
        );
        // 显式 blockIndex:续写最后一块;更早块、kind 不符与空洞均失败。
        observation
            .observe_delta(&delta("text", "d", Some(2)))
            .unwrap();
        assert_eq!(
            observation.preview().unwrap()[2],
            json!({"type": "text", "text": "cd"})
        );
        for bad in [
            delta("text", "x", Some(0)),
            delta("reasoning", "x", Some(2)),
            delta("text", "x", Some(9)),
            delta("side", "x", None),
            delta("text", "", None),
            json!({"type": "delta", "kind": "text", "text": 3}),
            json!({"type": "delta", "kind": "text", "blockIndex": true, "text": "x"}),
        ] {
            assert!(observation.observe_delta(&bad).is_err());
        }
        assert_eq!(observation.last_delta().unwrap()["sequence"], 5);
        // opaque 字段不展示。
        observation
            .observe_delta(&json!({"type":"delta","kind":"text","blockIndex":2,
                                   "text":"e","opaque":{"x":1}}))
            .unwrap();
        assert_eq!(
            observation.last_delta().unwrap().as_object().unwrap().len(),
            6
        );
        assert_eq!(
            observation.preview().unwrap()[2],
            json!({"type": "text", "text": "cde"})
        );
    }

    #[test]
    fn late_streams_never_reactivate_frozen_or_discarded_handles() {
        let mut frozen = Observation::default();
        frozen.bind_preview("req", 1, None);
        frozen
            .observe_delta(&json!({"type":"delta","kind":"text","text":"kept"}))
            .unwrap();
        let kept = frozen.preview().unwrap().to_vec();
        frozen.frozen = true;
        // 已封存句柄:迟到 chunk 既不折叠也不报错,非法字段同样被忽略。
        assert!(
            frozen
                .observe_delta(&json!({"type":"delta","kind":"text","text":"late"}))
                .unwrap()
                .is_none()
        );
        assert!(
            frozen
                .observe_delta(&json!({"type":"delta","kind":"bogus","text":"late"}))
                .unwrap()
                .is_none()
        );
        assert_eq!(frozen.preview().unwrap(), &kept[..]);
        let mut discarded = Observation::default();
        discarded.bind_preview("req", 2, None);
        discarded
            .observe_delta(&json!({"type":"delta","kind":"text","text":"x"}))
            .unwrap();
        discarded.discard();
        assert!(discarded.preview().is_none());
        assert!(discarded.last_delta().is_none());
        assert!(
            discarded
                .observe_delta(&json!({"type":"delta","kind":"text","text":"y"}))
                .unwrap()
                .is_none()
        );
        assert!(discarded.preview().is_none());
    }

    #[test]
    fn omitted_confirmation_is_retained_and_success_does_not_infer_finality() {
        let mut observation = Observation::default();
        observation
            .observe(&json!({"usage":{"input":100,"cacheRead":60},"finalFields":["input"]}))
            .unwrap();
        observation
            .observe(&json!({"usage":{"input":90.0,"output":0}}))
            .unwrap();
        observation
            .observe(&json!({"type":"result","text":"ok","stop":"stop"}))
            .unwrap();
        let mut attempt = json!({"status":"succeeded"});
        observation.merge_into(&mut attempt);
        assert_eq!(
            attempt["usage"],
            json!({"input":90,"cacheRead":60,"output":0})
        );
        assert_eq!(attempt["finalFields"], json!(["input"]));
        let mut unknown = Observation::default();
        unknown.observe(&json!({"usage":{"output":1}})).unwrap();
        let mut attempt = json!({"status":"succeeded"});
        unknown.merge_into(&mut attempt);
        assert!(attempt.get("finalFields").is_none());
        let mut empty = json!({"status":"failed"});
        Observation::default().merge_into(&mut empty);
        assert!(empty.get("usage").is_none());
        assert!(empty.get("finalFields").is_none());
    }

    #[test]
    fn malformed_observations_do_not_partially_replace_observed_fields() {
        let mut observation = Observation::default();
        observation
            .observe(&json!({"usage":{"input":100},"finalFields":["input"]}))
            .unwrap();
        for invalid in [
            json!({"usage":{"input":90,"output":-1}}),
            json!({"usage":{"input":90},"finalFields":["output"]}),
            json!({"usage":{"input":90,"output":9_007_199_254_740_992u64}}),
        ] {
            assert!(observation.observe(&invalid).is_err());
        }
        let mut terminal = json!({});
        observation.merge_into(&mut terminal);
        assert_eq!(terminal["usage"], json!({"input":100}));
        assert_eq!(terminal["finalFields"], json!(["input"]));
    }

    #[test]
    fn real_journal_rejection_retains_pending_and_observations_then_retry_freezes_exact_attempt() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut state = SessionState::new(Journal::open(&path).unwrap(), SessionKind::Generation);
        let pending = json!({"number":2,"status":"pending","startedAt":"original"});
        state.record_attempt("input", "summary", &pending).unwrap();
        let observations = state.observe_attempt("summary", 2).unwrap();
        lock(&observations)
            .observe(&json!({"usage":{"input":90,"output":0},"finalFields":["input"]}))
            .unwrap();
        let before = state.journal.records().clone();
        let seq = state.journal.seq();
        let terminal = json!({"number":2,"status":"failed","error":{"code":"transport"},"startedAt":"original"});
        let rejected = [
            change("attempt:summary:2".into(), terminal.clone()),
            change("cache".into(), json!({"text":"x".repeat(1_048_576)})),
        ];
        assert_eq!(
            state.append_observed_attempts(&rejected).unwrap_err().code,
            "record-too-large"
        );
        assert_eq!(state.journal.records(), &before);
        assert_eq!(state.journal.seq(), seq);
        assert_eq!(state.attempt_observations.len(), 1);
        assert!(!lock(&observations).frozen);
        state.record_attempt("input", "summary", &terminal).unwrap();
        let saved = state.journal.records()["attempt:summary:2"].clone();
        assert_eq!(saved["usage"], json!({"input":90,"output":0}));
        assert_eq!(saved["finalFields"], json!(["input"]));
        assert_eq!(saved["error"]["code"], "transport");
        assert_eq!(saved["startedAt"], "original");
        assert!(state.attempt_observations.is_empty());
        lock(&observations)
            .observe(&json!({"usage":{"input":999},"finalFields":["input"]}))
            .unwrap();
        assert!(
            !state
                .record_attempt(
                    "input",
                    "summary",
                    &json!({"number":2,"status":"succeeded"})
                )
                .unwrap()
        );
        assert_eq!(state.journal.records()["attempt:summary:2"], saved);
        state.journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.records()["attempt:summary:2"], saved);
    }

    #[tokio::test]
    async fn dispatch_liveness_starts_on_poll_and_outer_drop_keeps_observations_without_freezing() {
        struct Park(Arc<tokio::sync::Semaphore>);
        #[async_trait::async_trait]
        impl crate::llm::Protocol for Park {
            async fn stream(&self, _: Value) -> Result<crate::llm::ModelStream> {
                let observed = self.0.clone();
                Ok(Box::pin(async_stream::stream! {
                    yield Ok(json!({"type":"usage","usage":{"input":90}}));
                    observed.add_permits(1);
                    std::future::pending::<()>().await;
                }))
            }
        }
        let observations = Observations::default();
        let protocol = Park(Arc::new(tokio::sync::Semaphore::new(0)));
        let request = json!({"wireModel":"model","messages":[],"maxOutputTokens":10});
        let mut attempt = Box::pin(crate::core::model::run_attempt(
            Some(&protocol),
            &Value::Null,
            &request,
            "",
            None,
            observations.clone(),
        ));
        assert!(!lock(&observations).active);
        tokio::select! {
            outcome = &mut attempt => panic!("unexpected outcome: {outcome:?}"),
            permit = protocol.0.acquire() => { permit.unwrap().forget(); },
        }
        assert!(lock(&observations).active);
        drop(attempt);
        let observation = lock(&observations);
        assert!(!observation.active);
        assert!(!observation.frozen);
        let mut terminal = json!({});
        observation.merge_into(&mut terminal);
        assert_eq!(terminal["usage"]["input"], 90);
    }

    #[test]
    fn distinct_numbers_and_sibling_references_never_share_observations() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = SessionState::new(
            Journal::open(directory.path().join("session.jsonl")).unwrap(),
            SessionKind::Generation,
        );
        for (reference, number, input) in
            [("summary", 1, 11), ("summary", 2, 22), ("sibling", 1, 33)]
        {
            state
                .record_attempt(
                    "input",
                    reference,
                    &json!({"number":number,"status":"pending"}),
                )
                .unwrap();
            let observations = state.observe_attempt(reference, number).unwrap();
            lock(&observations)
                .observe(&json!({"usage":{"input":input}}))
                .unwrap();
        }
        for (reference, number, input) in
            [("summary", 2, 22), ("sibling", 1, 33), ("summary", 1, 11)]
        {
            state
                .record_attempt(
                    "input",
                    reference,
                    &json!({"number":number,"status":"failed"}),
                )
                .unwrap();
            assert_eq!(
                state.journal.records()[&format!("attempt:{reference}:{number}")]["usage"]["input"],
                input
            );
        }
    }
}
