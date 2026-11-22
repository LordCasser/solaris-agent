//! interactive 的持久批次组装:接纳、消息追加、排队丢弃与停止批。
//!
//! 这里决定"写什么",不决定"何时写":[coord](coord.rs) 的 session 方法在同一
//! 把锁里调用这些函数,并把结果作为一批提交,因此一次接纳、一次终态或一次
//! 停止要么整体可见,要么整体不可见。

use serde_json::{Value, json};

use super::super::state::{
    PRESERVE, SessionState, change, input_id, settled_as, settled_as_at, turn_id,
};
use crate::core::conversation::{closed_turn_at, message_change, new_turn};
use crate::core::surface::submission_view;
use crate::definitions::Channel;
use crate::errors::{Error, Result};
use crate::session::OPEN_TURNS;
use crate::session::QueueChoice;
use crate::session::Target;
use crate::util::{deadline_after, now};

/// 一次接纳的变更批与它的 input 记录。
pub(crate) struct Admission {
    pub changes: Vec<Value>,
    pub record: Value,
}

/// 一条被同批丢弃的排队输入及其当前投影。
pub(crate) type Discarded = (String, Value);

/// 校验本批采用之后的 queued 总数加尚未 staging 的接纳数量。
/// 普通接纳传空 changes 与 additional=1；interrupt 传完整候选与0。
pub(crate) fn require_capacity(
    state: &SessionState,
    channel: &Channel,
    changes: &[Value],
    additional: u64,
) -> Result<()> {
    let Some(capacity) = channel.max_queued_inputs() else {
        return Ok(());
    };
    let existing = state
        .order
        .iter()
        .filter(|request_id| {
            let id = input_id(request_id);
            let record = changes
                .iter()
                .rev()
                .find(|change| change["id"] == id)
                .map(|change| &change["value"])
                .or_else(|| state.input(request_id));
            record.is_some_and(|record| record["status"] == "queued")
        })
        .count();
    let admitted = changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .and_then(|id| id.strip_prefix("input:"))
                .is_some_and(|id| !state.inputs.contains_key(id))
                && change["value"]["status"] == "queued"
        })
        .count();
    if existing as u64 + admitted as u64 + additional > capacity {
        return Err(Error::new("queue-full", 429));
    }
    Ok(())
}

/// 组装一次接纳批:input 投递记录,立即纳入时连同它的 turn 与用户消息。
///
/// 空闲的主 conversation 把输入纳入为 accepted:它的 running turn、绑定
/// 与用户消息是一批。忙时只接纳为 queued——排队是投递状态,没有 turn,
/// turn 等真正纳入它的那批才创建。排队的输入保留自己的接纳期限,提升时
/// 不重算。
///
/// `active` 是调用方已经建立的"现在就纳入"这一判断,不由本函数从 `state.active`
/// 再推一遍:抢占槽位的判据属于调用点(空闲接纳看活动项,打断在途 turn 的入口
/// 一定按 next-turn 排队),而 `state.active` 只是运行期镜像——冷重放不重建它,
/// 于是同一份事实在两处推导会得到不同答案。
pub(crate) fn admission(
    state: &SessionState,
    channel: &Channel,
    request_id: &str,
    content: &str,
    active: bool,
) -> Result<Admission> {
    let branch_id = if state.interactive() {
        let index = crate::records::timeline::checked_timeline(state.journal.records())?;
        Some(
            index
                .current
                .as_ref()
                .map(|current| current.branch_id.clone())
                .ok_or_else(corrupt)?,
        )
    } else {
        None
    };
    admission_with_branch(
        state,
        channel,
        request_id,
        content,
        branch_id.as_deref(),
        active,
    )
}

/// 组装绑定到已由 session 提交边界确认的分支的 interactive 输入批。
pub(crate) fn admission_on_branch(
    state: &SessionState,
    channel: &Channel,
    request_id: &str,
    content: &str,
    branch_id: &str,
    active: bool,
) -> Result<Admission> {
    admission_with_branch(state, channel, request_id, content, Some(branch_id), active)
}

fn admission_with_branch(
    state: &SessionState,
    channel: &Channel,
    request_id: &str,
    content: &str,
    branch_id: Option<&str>,
    active: bool,
) -> Result<Admission> {
    let deadline = channel.timeout_ms().map(deadline_after);
    let mut record = json!({
        "requestId": request_id,
        "content": content,
        "status": if active { "accepted" } else { "queued" },
        "acceptedAt": now(),
        "admittedSeq": state.order.len() as u64 + 1,
    });
    if state.interactive() {
        record["branchId"] = json!(branch_id.ok_or_else(corrupt)?);
    }
    if let Some(deadline) = deadline.as_deref() {
        record["deadlineAt"] = json!(deadline);
    }
    let mut changes = Vec::new();
    if state.interactive() && active {
        let (turn, turn_value) = new_turn(request_id);
        record["turnId"] = json!(turn);
        changes.push(change(input_id(request_id), record.clone()));
        changes.push(change(turn_id(&turn), turn_value));
        let conversation = state.conversation.as_ref().ok_or_else(corrupt)?;
        stage_message(&mut changes, conversation, "user", content, &turn);
    } else {
        changes.push(change(input_id(request_id), record.clone()));
    }
    Ok(Admission { changes, record })
}

/// 追加一条消息并把 conversation 计数递增。
///
/// 每批最多追加一条消息,所以计数直接由当前记录推一位:消息下标与计数在
/// 同一批里一起提交,冷重放不会看到半条历史。
pub(crate) fn stage_message(
    changes: &mut Vec<Value>,
    conversation: &Value,
    role: &str,
    content: &str,
    turn: &str,
) {
    changes.push(message_change(conversation, role, content, turn));
    let mut bumped = conversation.clone();
    bumped["messageCount"] = json!(conversation["messageCount"].as_u64().unwrap_or(1) + 1);
    changes.push(change(
        crate::core::conversation::RECORD_KEY.to_owned(),
        bumped,
    ));
}

/// 把每条排队输入按原原因丢弃,返回它们的投影。
///
/// 未绑定 next-step 不进入丢弃级联，终态批最后按原 branch 统一退化。
/// 排队的输入没有 turn,丢弃只写它自己的投递记录与原因——不产生 turn。
///
/// 级联判的是这次提交**留下**的队列,不是它替换掉的那个:候选是已提交的排队
/// 输入加 `pending`——同一批才接纳为排队、投影里还没有的那些记录。`keep` 点名
/// 本批不得丢弃的 id(一个批次里同一个变更 id 只能出现一次),所以 `keep` 是
/// "这次不得丢弃谁"的唯一契约,而不是依赖迭代来源里恰好没有它。
/// 原轮在认领前终结时,同批把绑定该 turn 的未认领 pending 打断输入置为 discarded,保留原 turnId。
pub(crate) fn stage_pending_discard(
    state: &SessionState,
    changes: &mut Vec<Value>,
    turn: &str,
    code: &str,
    at: &str,
) -> Vec<Discarded> {
    let mut staged = Vec::new();
    for request_id in &state.order {
        let Some(record) = state.input(request_id) else {
            continue;
        };
        if record["status"] != "pending" || record["turnId"].as_str() != Some(turn) {
            continue;
        }
        let discarded = settled_as_at(record, "discarded", Some(code), at);
        changes.push(change(input_id(request_id), discarded.clone()));
        staged.push((request_id.clone(), discarded));
    }
    staged
}

pub(crate) fn stage_discards(
    state: &SessionState,
    changes: &mut Vec<Value>,
    code: &str,
    keep: Option<&str>,
    pending: &[Value],
) -> Vec<Discarded> {
    let mut staged = Vec::new();
    let committed = state
        .order
        .iter()
        .filter_map(|request_id| state.input(request_id));
    for record in committed.chain(pending.iter()) {
        let request_id = record["requestId"].as_str().unwrap_or_default();
        if Some(request_id) == keep
            || record["status"] != "queued"
            || (record["delivery"] == "next-step" && !record["turnId"].is_string())
        {
            continue;
        }
        let discarded = settled_as(record, "discarded", Some(code));
        changes.push(change(input_id(request_id), discarded.clone()));
        staged.push((request_id.to_owned(), discarded));
    }
    staged
}

/// 组装一次停止批:停止决定、被点名 turn 的 cancelled 终态、排队处置与
/// 未配对调用闭合。
///
/// 停止决定点名它停止的输入,所以重启后可以只收尾这一条,不波及停止之后
/// 才接纳的输入。目标必须绑在一条仍开放的 turn 上——排队投递没有 turn,
/// 也不是取消目标。已入史而未配对的工具调用在同批闭合,下一请求的历史
/// 始终配对。
///
/// `queue` 是调用方已解析的选择:`preserve` 让排队输入原地留下,并把这个意图
/// 写进停止决定本身,于是恢复时按同一选择处置、不重新按缺省丢弃。只有
/// `preserve` 才写字段——缺省值不写,参数出现之前的旧记录因此天然按
/// `discard` 读,无需迁移。没有队列的 kind 也照写:它记录的是调用方的选择,
/// 而"保留零个排队输入"恒成立。
///
/// `keep` 是与停止决定**同一批接纳**的输入 id:它在同一批里已有自己的投递记录,
/// 一个批次里同一个变更 id 只能出现一次,所以级联不得再写它。`pending` 是同一批
/// 才接纳、投影里还没有的记录,级联据此判"本批留下的队列"而不是被替换掉的那个。
pub(crate) fn stage_cancel(
    state: &SessionState,
    record: &Value,
    queue: QueueChoice,
    keep: Option<&str>,
    pending: &[Value],
) -> Result<(Vec<Value>, Value, Vec<Discarded>)> {
    let request_id = record["requestId"].as_str().unwrap_or_default();
    let stopped_at = now();
    let mut stop = json!({
        "status": "cancelled",
        "requestId": request_id,
        "requestedAt": stopped_at,
    });
    if queue == QueueChoice::Preserve {
        stop["queue"] = json!(PRESERVE);
    }
    let mut changes = vec![change("stop".to_owned(), stop)];
    if !state.interactive() {
        // generation 的输入就是它自己的处理记录:取消写在输入上。
        let stopped = settled_as(record, "cancelled", None);
        changes.push(change(input_id(request_id), stopped.clone()));
        return Ok((changes, stopped, Vec::new()));
    }
    let turn = record["turnId"].as_str().unwrap_or_default();
    let Some(current) = state
        .turns
        .get(turn)
        .filter(|turn| OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default()))
    else {
        return Err(Error::new("nothing-to-cancel", 409));
    };
    let stopped = closed_turn_at(current, "cancelled", None, None, &stopped_at);
    changes.push(change(turn_id(turn), stopped.clone()));
    // 未认领 pending 打断输入不属于 queued,在 preserve 下也同批丢弃且不晋升。
    let mut staged = stage_pending_discard(state, &mut changes, turn, "cancelled", &stopped_at);
    if queue == QueueChoice::Discard {
        staged.extend(stage_discards(
            state,
            &mut changes,
            "cancelled",
            keep,
            pending,
        ));
    }
    let mut closure_messages = Vec::new();
    crate::core::tool::stage_open_closures(
        state,
        Target::Main,
        &mut changes,
        &mut closure_messages,
        turn,
        request_id,
        "cancelled",
    );
    if let Some(conversation) = state.conversation.as_ref() {
        crate::core::conversation::append_messages(
            &mut changes,
            crate::core::conversation::RECORD_KEY,
            conversation,
            closure_messages,
            turn,
        );
    }
    // 停止决定级联取消本 turn 创建的全部委派 child(含其后代)。
    crate::core::conversation::delegation::stage_turn_closures(
        state,
        &mut changes,
        turn,
        "cancelled",
    );
    super::super::steer::stage_fallback(
        state,
        &mut changes,
        record["branchId"].as_str().ok_or_else(corrupt)?,
        keep,
    );
    Ok((changes, stopped, staged))
}

/// 把同批丢弃的排队输入逐一发布给它们的等待方。
pub(crate) fn publish_discards(state: &SessionState, discarded: &[Discarded]) {
    for (request_id, record) in discarded {
        if let Some(queued) = state.submissions.get(request_id) {
            queued.finish(submission_view(record, None));
        }
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::{admission_on_branch, require_capacity, stage_cancel};
    use crate::definitions::{Channel, InteractiveChannel, define_interactive_channel};
    use crate::session::QueueChoice;
    use crate::session::SessionKind;
    use crate::session::state::SessionState;
    use serde_json::json;

    fn channel(limits: Option<u64>) -> Channel {
        Channel::Interactive(
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "chat".into(),
                max_queued_inputs: limits,
                ..Default::default()
            })
            .unwrap(),
        )
    }

    fn state(directory: &std::path::Path) -> SessionState {
        let mut state = SessionState::new(
            crate::storage::Journal::open(directory.join("s.jsonl")).unwrap(),
            SessionKind::Interactive,
        );
        state.apply(&[
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 1}}),
            json!({"id": "message:c1:0", "value": {"index": 0, "role": "system", "content": "prefix"}}),
        ]);
        state
    }

    #[test]
    fn an_idle_conversation_admits_the_input_with_its_user_message() {
        let directory = tempfile::tempdir().unwrap();
        let state = state(directory.path());
        let admitted =
            admission_on_branch(&state, &channel(None), "r1", "hello", "b1", true).unwrap();
        assert_eq!(admitted.record["status"], "accepted");
        let ids: Vec<&str> = admitted
            .changes
            .iter()
            .map(|change| change["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids[0], "input:r1");
        assert!(ids[1].starts_with("turn:"));
        assert_eq!(ids[2], "message:c1:1");
        assert_eq!(admitted.changes[3]["value"]["messageCount"], 2);
        assert_eq!(
            admitted.record["turnId"], admitted.changes[1]["value"]["turnId"],
            "input 记录携带自己的 turn"
        );
        // 纳入即启动:turn 以 running 创建,不再有预建的 queued turn。
        assert_eq!(admitted.changes[1]["value"]["status"], "running");
    }

    #[test]
    fn a_busy_conversation_queues_the_input_without_a_turn() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(directory.path());
        state.active = Some("r1".into());
        let admitted =
            admission_on_branch(&state, &channel(None), "r2", "again", "b1", false).unwrap();
        assert_eq!(admitted.record["status"], "queued");
        assert!(
            admitted.record.get("turnId").is_none(),
            "排队是投递状态,没有 turn"
        );
        assert_eq!(
            admitted.changes.len(),
            1,
            "queued inputs stage only their delivery record"
        );
        assert_eq!(admitted.changes[0]["id"], "input:r2");
    }

    #[test]
    fn a_declared_capacity_bounds_the_queue() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(directory.path());
        state.active = Some("r1".into());
        state.apply(&[json!({"id": "input:r2", "value": {"requestId": "r2", "status": "queued", "content": "x"}})]);
        assert_eq!(
            require_capacity(&state, &channel(Some(1)), &[], 1)
                .unwrap_err()
                .code,
            "queue-full"
        );
        assert!(require_capacity(&state, &channel(Some(2)), &[], 1).is_ok());
        assert!(require_capacity(&state, &channel(None), &[], 1).is_ok());
    }

    #[test]
    fn a_stop_batch_closes_the_turn_and_discards_the_queue() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(directory.path());
        state.apply(&[
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                   "status": "running", "startedAt": "2026-01-01T00:00:00.000Z"}}),
            json!({"id": "input:r1", "value": {"requestId": "r1", "content": "a", "status": "accepted", "turnId": "t1", "branchId": "b1"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "content": "b", "status": "queued"}}),
        ]);
        let record = state.input("r1").cloned().unwrap();
        let (changes, stopped, discarded) =
            stage_cancel(&state, &record, QueueChoice::Discard, None, &[]).unwrap();
        // 终态唯一在 turn:cancelled 写在 t1 上,排队输入只写 discarded 投递态。
        assert_eq!(stopped["status"], "cancelled");
        assert_eq!(stopped["requestId"], "r1");
        assert_eq!(discarded.len(), 1);
        assert_eq!(discarded[0].1["code"], "cancelled");
        let ids: Vec<&str> = changes
            .iter()
            .map(|change| change["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["stop", "turn:t1", "input:r2"]);
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), ids.len(), "一批里同一个变更 id 只能出现一次");
    }

    /// 排队投递没有 turn,也不是取消目标:只能先取消持有槽位的开放 turn。
    #[test]
    fn cancelling_without_an_open_turn_is_nothing_to_cancel() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(directory.path());
        state.apply(&[json!({"id": "input:r1", "value": {"requestId": "r1",
                        "content": "a", "status": "queued"}})]);
        let record = state.input("r1").cloned().unwrap();
        let error = stage_cancel(&state, &record, QueueChoice::Discard, None, &[]).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("nothing-to-cancel", 409)
        );
    }
}
