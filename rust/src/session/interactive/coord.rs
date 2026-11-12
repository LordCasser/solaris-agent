//! interactive 的 session 协调:队列容量、FIFO 提升、终态提交与取消目标。
//!
//! 每次写入都在同一把锁里组装成一批(见 [batch](batch.rs))后提交,因此内存
//! 投影与冷重放得到同一队列位置。[batch](batch.rs) 决定写什么,这里决定何时写
//! 以及写完之后提升哪一条。

use std::sync::Arc;

use serde_json::{Value, json};

use super::super::Target;
use super::super::handle::{Session, start};
use super::super::state::{
    Finalize, OPEN_TURNS, SessionState, change, deadline_of, input_id, keeps_queue, settled_as,
    stopped_turn, turn_id,
};
use super::super::submission::Submission;
use super::batch::{Discarded, publish_discards, stage_discards, stage_message};
use crate::core::conversation::{closed_turn, new_turn};
use crate::core::surface::submission_view;
use crate::errors::{Error, Result};
use crate::util::expired;

impl Session {
    /// 提交一个 turn 终态:turn 关闭、追加消息与队列处置同批。
    ///
    /// 终态唯一在 turn:input 记录保持把它纳入的投递态,不复制结果或原因。
    /// 主 turn 失败或取消时同批丢弃尚未开始的排队输入(保留原原因)、闭合
    /// 未配对的工具调用并级联取消本 turn 创建的全部委派 child,保证下一请求
    /// 历史始终配对;成功的 turn 把队列留给随后的提升。`extra` 携带终态批要
    /// 一并提交的调用记录变更与消息值(end 完成)。已保存的停止决定优先,
    /// 因此恢复后迟到收尾的 turn 以 cancelled 结束而不是被丢弃,并且**按决定
    /// 自己的 queue 选择**处置队列:`preserve` 不丢弃,留给收尾之后的提升;
    /// 没有决定的纯业务失败仍按缺省丢弃。turn 已不在 running 时这次收尾是
    /// 空操作。
    ///
    /// `finalize` 说明结局是被服务判定的还是被崩溃丢掉的,由调用方给出而不是
    /// 从状态里再猜:同为 `failed` 的两种收尾对 `queue` 选择的适用范围不同
    /// (判据见 [`keeps_queue`]),而只有恢复路径知道自己是哪一种。
    /// 成功提交前同锁 claim 有效 steer 时返回 true，调用方继续原 turn；end
    /// 回执先于 steer 用户消息分配物理位置。false 表示已闭合或已失效。
    ///
    /// `details` 是失败终态自带的诊断,与 attempt 记录过同一道门后写到 turn 上:
    /// 只有这次收尾自己仍然是 `failed` 才写,成功、`cancelled` 与检查点都不带。
    ///
    /// `response` 是调用方实际采用的那份协议结果与最终派发的 request 引用,
    /// 只用于普通文本完成:最终 effective 终态仍是 completed 时,引用写进
    /// turn 的私有字段,assistant 消息在同一批里带上完整正文、blocks 与引用。
    /// 停止决定先行、被 claim 推迟或收尾成 failed/cancelled 时不写引用,消息
    /// 也只保留原正文形状;provider 自报的同名字段从不进入这里。
    pub(crate) fn close_turn(
        &self,
        submission: &Submission,
        request_id: &str,
        turn: &str,
        status: &str,
        output: Option<Value>,
        code: Option<&str>,
        details: Option<&Value>,
        assistant: Option<&str>,
        response: Option<(&Value, &str)>,
        extra_changes: &[Value],
        extra_messages: &[Value],
        finalize: Finalize,
    ) -> Result<bool> {
        let mut state = self.lock();
        let Some(current) = state.turns.get(turn).cloned() else {
            return Ok(false);
        };
        // blocked 检查点仍开放:停止与到期收尾要能关掉它。普通完成不能把检查点
        // 写成成功,那是续行之后的事。
        let open = current["status"] == "running"
            || (current["status"] == "blocked" && status != "completed");
        if !open || self.closing() {
            return Ok(false);
        }
        let by_stop = stopped_turn(state.stop.as_ref(), &current);
        let claim = if status == "completed" && by_stop.is_none() {
            super::super::steer::pending(&state, request_id)?
        } else {
            Default::default()
        };
        if claim.claimed {
            let mut changes = extra_changes.to_vec();
            super::super::steer::stage(
                &state,
                turn,
                &claim,
                &mut changes,
                extra_messages.to_vec(),
            )?;
            state.append(&changes)?;
            state.apply(&changes);
            publish_discards(&state, &claim.discarded);
            drop(state);
            self.notify_waiters();
            return Ok(true);
        }
        let mut terminal = by_stop
            .clone()
            .unwrap_or_else(|| closed_turn(&current, status, output.as_ref(), code));
        if let Some(deadline) = current.get("deadlineAt") {
            terminal["deadlineAt"] = deadline.clone();
        }
        let status = terminal["status"].as_str().unwrap_or_default().to_owned();
        // 失败诊断只随这次自己的 failed 终态落盘:停止决定赢下的 cancelled 不经营
        // 上一次原因,成功终态也没有诊断。写入前过与 attempt 记录同一道门。
        if status == "failed"
            && let Some(diagnostics) = crate::core::model::public_diagnostics(details)
        {
            terminal["details"] = diagnostics;
        }
        // 只有这次收尾自己仍然是 completed 才消费引用:被停止决定改写成
        // cancelled 的终态保持原形状,不借相等正文认领来源。
        let response = response.filter(|_| status == "completed");
        if let Some((_, reference)) = response {
            terminal["responseRef"] = json!(reference);
        }
        let mut changes = vec![change(turn_id(turn), terminal.clone())];
        changes.extend_from_slice(extra_changes);
        let mut messages = extra_messages.to_vec();
        let mut discarded = Vec::new();
        let cascade = matches!(status.as_str(), "failed" | "cancelled");
        if cascade {
            let cause = terminal["code"].as_str().unwrap_or(&status).to_owned();
            // 队列的处置读决定里持久化的 `queue`,但"读不读它"取决于收尾来源:
            // 决定点名本 turn、或这次收尾是崩溃丢掉的结局(决定仍有效,即使它
            // 点名的是崩溃前已收尾的另一条输入)才豁免;纯业务失败是它自己的
            // 判定,按缺省丢弃。放宽 `stopped_turn` 的点名匹配做不到这件事——
            // 那个匹配同时守着迟到终态不得改写决定,放宽会让任意业务失败都读到
            // 一份与它无关的旧决定。
            let preserved = keeps_queue(state.stop.as_ref(), by_stop.is_some(), finalize);
            // 丢弃时 `keep`/`pending` 都不传:这里没有同批接纳的输入。
            if !preserved {
                discarded = stage_discards(&state, &mut changes, &cause, None, &[]);
            }
            crate::core::tool::stage_open_closures(
                &state,
                Target::Main,
                &mut changes,
                &mut messages,
                turn,
                request_id,
                &cause,
            );
            crate::core::conversation::delegation::stage_turn_closures(
                &state,
                &mut changes,
                turn,
                &cause,
            );
        }
        if let Some(text) = assistant {
            let mut message = json!({"role": "assistant", "content": text});
            if let Some((result, reference)) = response {
                message["blocks"] = result["blocks"].clone();
                message["responseRef"] = json!(reference);
            }
            messages.push(message);
        }
        super::super::steer::stage(&state, turn, &claim, &mut changes, messages)?;
        discarded.extend(claim.discarded);
        super::super::steer::stage_fallback(
            &state,
            &mut changes,
            state
                .input(request_id)
                .and_then(|input| input["branchId"].as_str())
                .ok_or_else(corrupt)?,
            None,
        );
        state.append_with_point(&changes, Some("interactive-turn"))?;
        state.apply(&changes);
        publish_discards(&state, &discarded);
        super::super::steer::publish_turn(&state, turn);
        state.active = None;
        drop(state);
        self.notify_waiters();
        if cascade {
            crate::core::conversation::delegation::cancel_tasks(self, Some(turn));
        }
        submission.finish(submission_view(&terminal, None));
        Ok(false)
    }

    /// 以失败收尾一个 turn;followUp 按同一 code 处置，steer 同批退化后推进。
    ///
    /// `finalize` 由调用方给出:执行链的失败是服务自己的判定,恢复路径的
    /// `result-unknown` 是崩溃丢掉的结局。两者同样以 `failed` 收尾,但只有后者
    /// 继续读仍有效的那份 `preserve` 决定(见 [`keeps_queue`])。这是执行链
    /// 自己的失败,收尾后沿原 FIFO 推进;恢复收尾段不得走这里——它的晋升
    /// 属于获准续行(见 [`Self::settle_interrupted_turn`])。
    pub(crate) fn fail_turn(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        code: &str,
        finalize: Finalize,
        details: Option<&Value>,
    ) -> Result<()> {
        let turn = self.turn_of(request_id)?;
        self.close_turn(
            submission,
            request_id,
            &turn,
            "failed",
            None,
            Some(code),
            details,
            None,
            None,
            &[],
            &[],
            finalize,
        )?;
        // 业务失败留下的 fallback 沿原 FIFO 推进；已取消 turn 的迟到失败
        // 交给 abandon 在 join、stop-unknown 写账之后提升，不能抢先启动。
        if self
            .turn(&turn)
            .is_some_and(|current| current["status"] == "failed")
        {
            self.pump()?;
        }
        Ok(())
    }

    /// 恢复收尾段的中断输入收尾(design-f12 D3):与执行链失败同批落盘
    /// (followUp 处置、steer 退化、已保存停止决定优先),但不推进队列——
    /// 晋升与派发是续行,被拒的 recover 不得在此启动任何输入。
    ///
    /// `details` 是这条 turn 自己那轮已经落盘的失败诊断:恢复重放的是同一份
    /// 判定,因此与执行链失败一样过写入前那道门;没人判过的中断不带它。
    pub(crate) fn settle_interrupted_turn(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        code: &str,
        details: Option<&Value>,
    ) -> Result<()> {
        let turn = self.turn_of(request_id)?;
        self.close_turn(
            submission,
            request_id,
            &turn,
            "failed",
            None,
            Some(code),
            details,
            None,
            None,
            &[],
            &[],
            Finalize::Interrupted,
        )?;
        self.discard_expired_heads()
    }

    /// 只把队首之前已过期的排队项改成 `discarded`/`deadline` 并发布(持久
    /// 修订),不晋升存活队首、不派发、不重装调度:这是 recover 收尾段的纯
    /// 事实处置;晋升属于获准续行的 [`Self::pump`]。
    pub(crate) fn discard_expired_heads(self: &Arc<Self>) -> Result<()> {
        let mut state = self.lock();
        if !state.interactive() {
            return Ok(());
        }
        let expired = queue_head(&state).expired;
        if expired.is_empty() {
            return Ok(());
        }
        let mut changes = Vec::new();
        let mut discarded: Vec<Discarded> = Vec::new();
        for request_id in expired {
            let record = state.input(&request_id).ok_or_else(corrupt)?;
            // 与 pump 的丢弃同形状:只改投递状态并留下原因,没有 turn 可建。
            let dropped = settled_as(record, "discarded", Some("deadline"));
            changes.push(change(input_id(&request_id), dropped.clone()));
            discarded.push((request_id, dropped));
        }
        state.append(&changes)?;
        state.apply(&changes);
        publish_discards(&state, &discarded);
        Ok(())
    }

    /// 以成功收尾一个 turn:assistant 消息与终态同批入史,随后启动队首。
    ///
    /// `response` 是调用方这一次实际采用的协议结果与最终派发的 request 引用;
    /// 完成门在锁内复查后仍然完成时,终态带私有引用、assistant 消息带完整
    /// 正文与 blocks。被 claim 推迟或停止决定先行时不写引用。
    pub(crate) fn complete_turn(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        text: &str,
        response: Option<(&Value, &str)>,
    ) -> Result<bool> {
        let turn = self.turn_of(request_id)?;
        let deferred = self.close_turn(
            submission,
            request_id,
            &turn,
            "completed",
            Some(json!(text)),
            None,
            None,
            Some(text),
            response,
            &[],
            &[],
            // 成功是服务自己作出的判定:队列留给随后的提升。
            Finalize::Judged,
        )?;
        if !deferred {
            self.pump()?;
        }
        Ok(deferred)
    }

    /// 以 end 参数作为 turn output 收尾:end 回执与终态同批入史,随后启动队首。
    pub(crate) fn complete_turn_with(
        self: &Arc<Self>,
        submission: &Submission,
        record: &Value,
        output: Value,
        extra_changes: &[Value],
        extra_messages: &[Value],
    ) -> Result<bool> {
        let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
        let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
        let deferred = self.close_turn(
            submission,
            &request_id,
            &turn,
            "completed",
            Some(output),
            None,
            None,
            None,
            // end 的结构化候选不是模型正文,不携带任何响应引用。
            None,
            extra_changes,
            extra_messages,
            // end 完成同样是判定:退出码路径不经过恢复。
            Finalize::Judged,
        )?;
        if !deferred {
            self.pump()?;
        }
        Ok(deferred)
    }

    /// 完成被内部消息、child join 或 steer 推迟时，先配齐原 end，再纳入 pending。
    pub(crate) fn defer_main_end(
        &self,
        record: &Value,
        extra_changes: &[Value],
        extra_messages: &[Value],
    ) -> Result<()> {
        let mut state = self.lock();
        let request_id = record["requestId"].as_str().ok_or_else(corrupt)?;
        if self.closing() || state.settled_for(request_id) {
            return Ok(());
        }
        let turn = record["turnId"].as_str().ok_or_else(corrupt)?;
        let claim = super::super::steer::pending(&state, request_id)?;
        let mut changes = extra_changes.to_vec();
        super::super::steer::stage(&state, turn, &claim, &mut changes, extra_messages.to_vec())?;
        state.append(&changes)?;
        state.apply(&changes);
        publish_discards(&state, &claim.discarded);
        drop(state);
        self.notify_waiters();
        Ok(())
    }

    /// 一条输入所属的 turn;记录缺失或没有绑定的 turn 是会话损坏。
    fn turn_of(&self, request_id: &str) -> Result<String> {
        let state = self.lock();
        state
            .input(request_id)
            .and_then(|record| record["turnId"].as_str())
            .filter(|turn| state.turns.contains_key(*turn))
            .map(str::to_owned)
            .ok_or_else(corrupt)
    }

    /// 主 conversation 空闲时启动队首的排队输入。
    ///
    /// 只有队列头部可以开始:更早的开放 turn(running 或 blocked 检查点)
    /// 挡住队列,不越过它抢跑;已收尾 turn 的输入不再挡路。队首之前已过期的
    /// 排队项在同一批里改成 `discarded`/`deadline` 并发布给等待方:它们不创建
    /// turn、不追加用户消息、不发起模型调用。第一条有效项按它自己的接纳时刻
    /// 与期限晋升,提升不重算期限;队列全部过期时只提交丢弃批。
    pub(crate) fn pump(self: &Arc<Self>) -> Result<bool> {
        let (head, submission) = {
            let mut state = self.lock();
            if !state.interactive() || state.active.is_some() {
                return Ok(false);
            }
            let QueueHead { expired, head } = queue_head(&state);
            if expired.is_empty() && head.is_none() {
                return Ok(false);
            }
            let mut changes = Vec::new();
            let mut discarded: Vec<Discarded> = Vec::new();
            for request_id in expired {
                let record = state.input(&request_id).ok_or_else(corrupt)?;
                // 与 batch::stage_discards 同一记录形状:只改投递状态并把原因
                // 留在输入上,没有 turn 可建。
                let dropped = settled_as(record, "discarded", Some("deadline"));
                changes.push(change(input_id(&request_id), dropped.clone()));
                discarded.push((request_id, dropped));
            }
            if let Some(request_id) = &head {
                stage_promotion(&state, &mut changes, request_id)?;
            }
            state.append(&changes)?;
            state.apply(&changes);
            publish_discards(&state, &discarded);
            if let Some(request_id) = &head {
                state.active = Some(request_id.clone());
            }
            let submission = head
                .as_ref()
                .and_then(|request_id| state.submissions.get(request_id).cloned());
            (head, submission)
        };
        if let Some(request_id) = head {
            if let Some(submission) = submission {
                start(self, &submission, &request_id);
            }
            return Ok(true);
        }
        Ok(false)
    }
}

/// 显式续行重新打开一条 blocked turn:回到 running,去掉检查点的原因与时刻。
///
/// 不新建 turn、不改队列。续行写在 `execute` 放行之后,这里只落事实。
pub(crate) fn reopen_turn(session: &Arc<Session>, turn: &str) -> Result<()> {
    let mut state = session.lock();
    let Some(current) = state.turns.get(turn).cloned() else {
        return Err(corrupt());
    };
    if current["status"] != "blocked" || session.closing() {
        return Ok(());
    }
    let mut reopened = current;
    reopened["status"] = json!("running");
    reopened.as_object_mut().map(|object| {
        object.remove("code");
        object.remove("blockedAt");
    });
    let changes = vec![change(turn_id(turn), reopened)];
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 在锁内把队首纳入:同批创建它的 running turn、绑定与用户消息。
///
/// turn 只在纳入时存在;排队的输入保留自己的接纳时刻与期限,提升不重算。
fn stage_promotion(state: &SessionState, changes: &mut Vec<Value>, request_id: &str) -> Result<()> {
    let record = state.input(request_id).cloned().ok_or_else(corrupt)?;
    let (turn, turn_value) = new_turn(request_id);
    let conversation = state.conversation.clone().ok_or_else(corrupt)?;
    let mut started = record.clone();
    started["status"] = json!("accepted");
    started["turnId"] = json!(turn);
    changes.push(change(input_id(request_id), started));
    changes.push(change(turn_id(&turn), turn_value));
    stage_message(
        changes,
        &conversation,
        "user",
        record["content"].as_str().unwrap_or_default(),
        &turn,
    );
    Ok(())
}

/// 队列头部扫描结果:第一条可开始的 queued 输入,以及它之前的过期排队项。
struct QueueHead {
    /// 队首;更早的开放 turn 挡住队列时为空。
    head: Option<String>,
    /// `head` 之前已过期的排队项,按接纳顺序。
    expired: Vec<String>,
}

/// 队列头部可以开始的输入。
///
/// 严格按接纳顺序扫描:遇到第一条 queued 就判它的期限——已过期就收进
/// `expired` 继续看下一条,否则它就是队首;在任一 queued 之前遇到仍开放的
/// turn(running 或 blocked 检查点)说明队列被挡住,不越过它抢跑,它后面的
/// 排队项也不在此刻处置;已收尾 turn 的输入不挡队列。
fn queue_head(state: &SessionState) -> QueueHead {
    let mut expired_heads = Vec::new();
    for request_id in &state.order {
        let Some(record) = state.input(request_id) else {
            continue;
        };
        if record["status"] == "queued" {
            // 未消费 next-step 只能由终态批退化，pump 不私自改投递位置。
            if record["delivery"] == "next-step" {
                return QueueHead {
                    head: None,
                    expired: expired_heads,
                };
            }
            if expired(deadline_of(record).as_deref()) {
                expired_heads.push(request_id.clone());
                continue;
            }
            return QueueHead {
                head: Some(request_id.clone()),
                expired: expired_heads,
            };
        }
        let holding = record["turnId"]
            .as_str()
            .and_then(|turn| state.turns.get(turn))
            .is_some_and(|turn| OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default()));
        if holding {
            return QueueHead {
                head: None,
                expired: expired_heads,
            };
        }
    }
    QueueHead {
        head: None,
        expired: expired_heads,
    }
}

/// 取消目标:正在执行的主 turn,否则最近的已纳入输入。
///
/// 开放 turn(running 或 blocked)优先;turn 已收尾的目标由调用方原样返回
/// 它的原结果。排队投递没有 turn,当没有开放 turn 时它不是取消目标。
pub(crate) fn cancel_target(state: &SessionState) -> Option<Value> {
    if let Some(active) = state.active.as_deref() {
        return state.input(active).cloned();
    }
    if state.interactive() {
        for request_id in &state.order {
            let record = &state.inputs[request_id];
            let open = record["turnId"]
                .as_str()
                .and_then(|turn| state.turns.get(turn))
                .is_some_and(|turn| {
                    OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
                });
            if open {
                return Some(record.clone());
            }
        }
        for request_id in state.order.iter().rev() {
            let record = &state.inputs[request_id];
            if record["turnId"].is_string() {
                return Some(record.clone());
            }
        }
        return None;
    }
    state.last_input().cloned()
}

/// 一个被点名的 turn 所属的输入:主 conversation 的判据就是"有输入绑定它"。
///
/// child 与调查 turn 同样记在 `state.turns` 里(它们由 `turn:` 前缀的变更建),
/// 但它们的 `requestId` 是父输入的 requestId——只按 turn 表解析会把父输入当成
/// 取消目标。因此归属判据取绑定关系,与读投影、恢复收养用的是同一条:没有输入
/// 绑定它就不是本 session 主对话的 turn,与未知 id 同为"解析不出目标",错误由
/// 调用方按 `nothing-to-cancel` 报出。已终结的 turn 仍然解析成功,交给已收尾
/// 只读路径返回原终态,于是丢失的取消回执可以重试。
pub(crate) fn turn_target(state: &SessionState, turn: &str) -> Option<Value> {
    state
        .order
        .iter()
        .filter_map(|request_id| state.input(request_id))
        .find(|record| record["turnId"].as_str() == Some(turn))
        .cloned()
}

/// 主 conversation 或 turn 记录缺失:日志与 channel 声明不一致。
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::queue_head;
    use crate::session::SessionKind;
    use crate::session::state::SessionState;
    use serde_json::json;

    fn state(directory: &std::path::Path) -> SessionState {
        SessionState::new(
            crate::storage::Journal::open(directory.join("s.jsonl")).unwrap(),
            SessionKind::Interactive,
        )
    }

    #[test]
    fn the_queue_head_stops_at_an_open_earlier_turn() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(directory.path());
        // blocked 检查点在 turn 上:它仍占住槽位,挡住队列。
        state.apply(&[
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                   "status": "blocked", "code": "authorization-unavailable",
                   "startedAt": "2026-01-01T00:00:00.000Z"}}),
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "accepted", "turnId": "t1"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "queued"}}),
        ]);
        assert!(queue_head(&state).head.is_none(), "开放 turn 挡住队列");
        state.apply(&[
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                   "status": "cancelled",
                   "startedAt": "2026-01-01T00:00:00.000Z", "endedAt": "2026-01-01T00:00:01.000Z"}}),
        ]);
        assert_eq!(
            queue_head(&state).head.as_deref(),
            Some("r2"),
            "已收尾 turn 不挡队列"
        );
    }
}
