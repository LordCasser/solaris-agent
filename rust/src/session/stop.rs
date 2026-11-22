//! 停止决定与有限收尾:取消、blocked 检查点、已收尾守卫与关闭。
//!
//! 停止优先顺序(session-service「有限取消与关闭」)的第一性规则:已有终态
//! 只读;已保存的停止决定继续收尾并保留原原因。停止决定与 cancelled 终态
//! 在同一批提交,之后一切迟到写入(attempt、终态)都被
//! [`SessionState::settled_for`](super::state::SessionState::settled_for) 守卫
//! 拒绝,只能做有限的本地收尾。

use std::sync::Arc;

use serde_json::{Value, json};

use super::SessionKind;
use super::handle::{Session, validate_input};
use super::interactive::{
    Discarded, admission, admission_on_branch, cancel_target, publish_discards, require_capacity,
    stage_cancel, turn_target,
};
use super::r#loop as loop_session;
use super::read::open_work_of;
use super::state::{OPEN_TURNS, SessionState, TERMINAL, change, settled_as, turn_id};
use super::submission::Submission;
use super::workflow;
use crate::core::surface::submission_view;
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::timeline;
use crate::storage::Journal;
use crate::util::now;

/// 取消目标分支与两个正交选择:`scope` 决定停不停未来触发,`queue` 决定排队输入的处置。
///
/// 取消与组合打断对 interactive/workflow 省略 `branch_id` 时在宿主取消
/// 授权之前捕获 current；组合打断命中旧 requestId 时只做当前 cancel/read 检查。
/// `scope`/`queue` 可省略,由 [`resolve_cancel`] 按 kind 补上缺省。
/// 两项选择取枚举值,未知取值在类型上不可表达。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CancelOptions<'a> {
    /// interactive/workflow 的目标分支;显式空值为 `invalid-branch-id`,
    /// generation/loop 显式指定时为 `unsupported-capability`。
    pub branch_id: Option<&'a str>,
    /// 停不停未来触发;省略时 loop 取 [`CancelScope::Session`],其余取
    /// [`CancelScope::CurrentTurn`]。
    pub scope: Option<CancelScope>,
    /// 排队输入的处置;省略时取 [`QueueChoice::Discard`]。
    pub queue: Option<QueueChoice>,
}

/// 取消的范围:`Session` 含未来触发(loop 的调度停止属此),`CurrentTurn` 只停当前轮。
///
/// 只有 loop 有未来触发,其余 kind 的两种取值同义——所以缺省按 kind 取,
/// 而不是把两种取值合并成一个布尔开关。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelScope {
    CurrentTurn,
    Session,
}

/// 排队输入的处置:`Discard` 丢弃 followUp，未 claim steer 同批退化；`Preserve` 保留队列。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueChoice {
    Discard,
    Preserve,
}

/// 按 kind 补齐一次取消的两个参数。
///
/// `scope` 的缺省跟随各 kind 的现行语义:loop 的会话级取消一直覆盖未来触发,
/// 其余 kind 只有"当前轮"这一种可能的读法。`queue` 一律缺省 `discard`——参数
/// 出现之前写下的每条停止记录都以省略该字段表达它,因此缺省值不需要迁移。
pub(crate) fn resolve_cancel(
    kind: SessionKind,
    options: CancelOptions<'_>,
) -> (CancelScope, QueueChoice) {
    let scope = options.scope.unwrap_or(if kind == SessionKind::Loop {
        CancelScope::Session
    } else {
        CancelScope::CurrentTurn
    });
    (scope, options.queue.unwrap_or(QueueChoice::Discard))
}

impl Session {
    /// 保存停止决定,结束被点名的输入,返回终态视图。
    ///
    /// 停止决定、cancelled 终态以及 interactive 的排队处置在同一批提交,因此
    /// 迟到的模型结果只能做守卫允许的有限收尾。interactive 的目标绑在开放
    /// turn 上,终态写在 turn;已收尾的目标只返回原视图——interactive 从它
    /// 的 turn 读,不波及之后的 turn。驱动任务随后被等待并结算:被放弃的
    /// attempt 记为 `stop-unknown`,已保存的决定不会被随后的收尾改写。
    ///
    /// `branch_id` 在授权前捕获目标,最终停止提交锁内再核对 current。
    /// `scope`/`queue` 参数化这一批,而不是开出第二条停止路径:决定仍然
    /// 点名它停掉的输入,队列选择写进决定本身,于是重启后的收尾读到同一个意图。
    pub async fn cancel(self: &Arc<Self>, options: CancelOptions<'_>) -> Result<Value> {
        let branch = self.capture_cancel_branch(options.branch_id)?;
        self.check("cancel")?;
        let (scope, queue) = resolve_cancel(self.kind(), options);
        if self.channel().is_loop() {
            return self.cancel_loop(scope, queue).await;
        }
        if self.channel().is_interactive() {
            let manual = {
                let state = self.lock();
                let open_turn = state.active.is_some()
                    || state.order.iter().any(|id| {
                        state
                            .input(id)
                            .and_then(|record| record["turnId"].as_str())
                            .and_then(|turn| state.turns.get(turn))
                            .is_some_and(|turn| {
                                OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
                            })
                    });
                if open_turn {
                    None
                } else {
                    super::summary_resume::open_manual(&state)?
                }
            };
            if let Some(op) = manual {
                return super::summary_resume::cancel_manual(self, &op, branch.as_deref()).await;
            }
        }
        let record = {
            let state = self.lock();
            require_cancel_branch(&state, branch.as_deref())?;
            match branch.as_deref() {
                Some(branch) => branch_cancel_target(&state, branch),
                None => cancel_target(&state),
            }
        };
        let Some(record) = record else {
            return Err(Error::new("nothing-to-cancel", 409));
        };
        self.stop_target(record, scope, queue, branch.as_deref())
            .await
    }

    /// 只捕获目标,不在授权前判 stale:精确已终结 turn 可以重试冻结分支的原回执。
    fn capture_cancel_branch(&self, requested: Option<&str>) -> Result<Option<String>> {
        // generation/loop 不捕获分支,也不在原 cancel 授权前新增状态锁竞争。
        if matches!(
            SessionKind::of(self.channel()),
            SessionKind::Generation | SessionKind::Loop
        ) {
            return if requested.is_some() {
                Err(Error::new("unsupported-capability", 400))
            } else {
                Ok(None)
            };
        }
        if requested.is_some_and(str::is_empty) {
            return Err(Error::new("invalid-branch-id", 400));
        }
        let state = self.lock();
        Ok(Some(requested.unwrap_or(cancel_branch(&state)?).to_owned()))
    }

    /// loop 的目标解析与调度停止必须和定时接纳竞争同一次提交锁。
    ///
    /// 接纳先提交就按当前事实收掉该轮;停止先提交则 admit 不得再初始化新轮。
    /// 这里只组合现有停止批和收尾,不另建一份调度或停止决定。
    async fn cancel_loop(
        self: &Arc<Self>,
        scope: CancelScope,
        queue: QueueChoice,
    ) -> Result<Value> {
        let (view, submission) = {
            let mut state = self.lock();
            match loop_session::unfinished(&state) {
                Some(record) => {
                    let (changes, stopped, discarded) =
                        stage_stop(&state, &record, scope, queue, None, &[])?;
                    let submission = apply_stop(&mut state, &changes, &discarded)?;
                    (submission_view(&stopped, None), Some(submission))
                }
                None => (self.stop_idle_loop(&mut state, scope)?, None),
            }
        };
        if let Some(submission) = submission {
            self.notify_waiters();
            crate::core::conversation::delegation::cancel_tasks(self, None);
            self.abandon(submission, view.clone()).await?;
        }
        Ok(view)
    }

    /// 取消一条被点名的主 conversation turn:只换目标解析,停止批不变。
    ///
    /// 与 [`Session::cancel`] 分成两个入口而非一个 `Option` 参数:两者解析目标
    /// 的方式不同(会话级取消按活动项与开放 turn 挑一条,这里只认被点名的
    /// turn),而目标一旦确定,后面的路径完全一致——已收尾只读返回原终态,
    /// 开放则走同一个 [`Session::stop_target`],因此停止决定、cancelled 终态、
    /// 排队处置、调用闭合与 child 级联都不在这里多写一遍。非 interactive 没有
    /// turn 记录,未知 id 与不属于本主对话的 turn(委派 child、调查)同样解析
    /// 不出输入,三者都是既有的 `nothing-to-cancel` 409,不新增错误码。
    /// `options` 与 [`Session::cancel`] 同义,经同一个 [`resolve_cancel`] 补齐。
    pub async fn cancel_turn(
        self: &Arc<Self>,
        turn: &str,
        options: CancelOptions<'_>,
    ) -> Result<Value> {
        let branch = self.capture_cancel_branch(options.branch_id)?;
        self.check("cancel")?;
        let (scope, queue) = resolve_cancel(self.kind(), options);
        let record = {
            let state = self.lock();
            let record = state
                .interactive()
                .then(|| turn_target(&state, turn))
                .flatten()
                .filter(|record| record["branchId"].as_str() == branch.as_deref())
                .ok_or_else(|| Error::new("nothing-to-cancel", 409))?;
            // 精确终态仅要求原输入归属匹配与当前 cancel 权,不要求分支仍 current。
            if let Some(view) = Self::settled_cancel(&state, &record)? {
                return Ok(view);
            }
            record
        };
        self.stop_target(record, scope, queue, branch.as_deref())
            .await
    }

    /// 停止一个已解析出的目标:已收尾只读,否则提交停止批并等驱动任务结算。
    ///
    /// 两个取消入口共用这一段,所以"按 turnId 取消"与"按会话取消"在批量提交
    /// 之后的行为只可能相同。结算之后推进队首:`queue=preserve` 留下的排队输入
    /// 必须有人启动,否则"保留"就只是把它们留在无人推进的状态。
    async fn stop_target(
        self: &Arc<Self>,
        record: Value,
        scope: CancelScope,
        queue: QueueChoice,
        expected_branch: Option<&str>,
    ) -> Result<Value> {
        {
            let state = self.lock();
            require_cancel_branch(&state, expected_branch)?;
            if let Some(view) = Self::settled_cancel(&state, &record)? {
                return Ok(view);
            }
        }
        let (view, submission) = self.commit_stop(&record, scope, queue, expected_branch)?;
        self.abandon(submission, view.clone()).await?;
        Ok(view)
    }

    /// 有限收尾一条被停的输入:发布终态、协作取消、等驱动任务结算,再写账与提升。
    ///
    /// 取消与打断并发送共用它,所以两条入口在批量提交之后的行为只可能相同。
    /// 写账按 canonical input 的冻结 request 归属结算全部 pending，再沿原 FIFO
    /// 推进；新 turn 的 attempt 不属于本次结算。`queue=discard` 仍可能留下 fallback steer。
    async fn abandon(self: &Arc<Self>, submission: Arc<Submission>, view: Value) -> Result<()> {
        submission.finish(view);
        submission.cancel();
        submission.join().await;
        self.record_stop_unknown(Some(&submission.request_id))?;
        self.pump()?;
        Ok(())
    }

    /// 已收尾取消目标的原视图;还有工作可停时是 None。
    ///
    /// interactive 的目标绑定了 turn:turn 仍开放(running/blocked)时走停止
    /// 批,turn 已收尾时返回那个终态;排队投递没有 turn,没有可取消的工作。
    /// 其他 kind 的输入就是自己的处理记录,按它的终态词汇原样返回。
    fn settled_cancel(state: &SessionState, record: &Value) -> Result<Option<Value>> {
        if state.interactive() {
            let turn = record["turnId"]
                .as_str()
                .and_then(|turn| state.turns.get(turn));
            let Some(turn) = turn else {
                return Err(Error::new("nothing-to-cancel", 409));
            };
            if OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default()) {
                return Ok(None);
            }
            return Ok(Some(submission_view(record, Some(turn))));
        }
        if TERMINAL.contains(&record["status"].as_str().unwrap_or_default()) {
            return Ok(Some(submission_view(record, None)));
        }
        Ok(None)
    }

    /// 提交一次取消的停止批,返回被停输入的终态视图与它的提交句柄。
    ///
    /// 组批([`stage_stop`])与落盘([`apply_stop`])是在同一把锁里接起来的两段:
    /// 中间没有 `await`,决定与它处置的一切作为一次提交落盘,所以不存在"决定已存
    /// 但后果未存"的可见形态。分段是为了让需要把别的事实并入同一批的
    /// [`Session::interrupt_and_send`] 能一次 `journal.append`——取消自己只是把它
    /// 们接起来,行为与分段之前相同。
    fn commit_stop(
        &self,
        record: &Value,
        scope: CancelScope,
        queue: QueueChoice,
        expected_branch: Option<&str>,
    ) -> Result<(Value, Arc<Submission>)> {
        let (view, submission) = {
            let mut state = self.lock();
            // 目标解析之后仍可有其他线程 rewind;必须与组批和落盘持同一把锁。
            require_cancel_branch(&state, expected_branch)?;
            let (changes, stopped, discarded) =
                stage_stop(&state, record, scope, queue, None, &[])?;
            let submission = apply_stop(&mut state, &changes, &discarded)?;
            (submission_view(&stopped, None), submission)
        };
        self.notify_waiters();
        crate::core::conversation::delegation::cancel_tasks(self, None);
        Ok((view, submission))
    }

    /// 事务化打断并发送:在一次提交里接纳新输入并保存停止决定。
    ///
    /// 新输入的接纳与"停掉它取代的那一轮"是**一次** `journal.append`,不是两次。
    /// 一批就是一个 JSONL 行,所以"turn 已停但指令没进来"是日志无法表达的状态
    /// ——失败原子性属于提交本身,这也是这里不需要回滚的原因;只有分两次提交的
    /// 调用方才必须在第二次失败时撤销第一次。
    ///
    /// `request_id` 是幂等键,与 [`Session::submit`] 同义:重放在当前 cancel 与
    /// read 权成立时返回原句柄,不再校验本次 branch/content/turn/kind,也不再停
    /// 别的 turn。cancel 授权可重入接纳同 ID,因此授权后在最终锁内重新查表。
    ///
    /// 新 ID 在 cancel 授权前捕获显式分支或 current,最终提交锁内复核它仍是
    /// current。空闲或精确 turn 已终结时退化为纯接纳,锁外经
    /// [`Session::submit_on_branch`] 保持捕获目标,不写停止记录;不同于
    /// [`Session::cancel_turn`],新输入不能借冻结分支的终态回执绕过 current。
    /// generation/loop 不支持显式 branch,默认形式仍退化为原 submit。
    ///
    /// `turn` 只解析目标分支自己的主输入绑定,归属不符或未知为
    /// `nothing-to-cancel` 409;省略时只选捕获分支自己接纳的输入。
    /// `scope`/`queue` 经 [`resolve_cancel`] 解析,由原 [`stage_stop`] 组装。
    /// 新输入按 next-turn 登记,在停止收尾后提升。cancel 授权保留在幂等返回
    /// 之前,拒绝时不得静默降级为纯接纳;旧句柄的 read 检查始终在状态锁外。
    pub async fn interrupt_and_send(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        options: CancelOptions<'_>,
        turn: Option<&str>,
    ) -> Result<Arc<Submission>> {
        // 旧 ID 不重做本次参数的分支/kind 校验;新 ID 才在 cancel 授权前捕获目标。
        let existing = {
            let state = self.lock();
            state.submissions.contains_key(request_id)
        };
        if !existing {
            // design-f12 D1:本入口接纳的新输入先过共享 submit 门,拒绝时零
            // 接纳、零停止(不触发它携带的打断);非法 ID 也先过门再依次经
            // cancel/格式校验拒绝(该入口天然为"查找→门→业务"序)。空闲退化
            // 走 submit 时入口门与接纳门各记一次 submit(固化序列,不加跳过参数)。
            self.check("submit")?;
        }
        let branch = if existing {
            None
        } else {
            self.capture_cancel_branch(options.branch_id)?
        };
        self.check("cancel")?;
        let (scope, queue) = resolve_cancel(self.kind(), options);
        let (submission, stopped, view) = {
            // 授权可重入并接纳同 ID,因此在最终锁内先重新查幂等表。交付旧句柄前
            // 放锁检查当前 read;任何宿主回调都不持有 SessionState guard。
            let mut state = self.lock();
            if let Some(existing) = state.submissions.get(request_id).cloned() {
                drop(state);
                self.check("read")?;
                return Ok(existing);
            }
            super::summary_resume::require_no_manual(&state)?;
            validate_input(request_id, content)?;
            require_cancel_branch(&state, branch.as_deref())?;
            // 目标解析、退化判定、组批与落盘都在同一把锁内、中间没有 await。
            let record = match turn {
                Some(turn) if state.interactive() => Some(
                    turn_target(&state, turn)
                        .filter(|record| record["branchId"].as_str() == branch.as_deref())
                        .ok_or_else(|| Error::new("nothing-to-cancel", 409))?,
                ),
                Some(_) => None,
                None => match branch.as_deref() {
                    Some(branch) => branch_cancel_target(&state, branch),
                    None => cancel_target(&state),
                },
            };
            let open = has_open_turn(&state, record.as_ref());
            // 无开放目标时走原接纳边界,显式带上已捕获分支,不能在授权重入后
            // 重新捕获 current。精确已终结 turn 也接纳新输入,不是 cancel 的返旧回执。
            if !open {
                drop(state);
                return match branch.as_deref() {
                    Some(branch) => self.submit_on_branch(request_id, content, branch),
                    None => self.submit(request_id, content),
                };
            }
            let stopped = record.expect("an open turn implies a resolved target");
            // 容量在完整候选组批后检查，discard 仍保留未 claim 的 steer。
            // 忙时已有开放 turn,新输入按 next-turn 目标排队,因此 `active` 恒为
            // false:槽位判据属于本入口,不由 `admission` 再从 `state.active` 推
            // 一遍(运行期镜像在冷重放后为空,两处推导会得到不同答案)。
            let mut admitted = match branch.as_deref() {
                Some(branch) => {
                    admission_on_branch(&state, self.channel(), request_id, content, branch, false)?
                }
                None => admission(&state, self.channel(), request_id, content, false)?,
            };
            let (stop_changes, stopped_terminal, discarded) = stage_stop(
                &state,
                &stopped,
                scope,
                queue,
                Some(request_id),
                std::slice::from_ref(&admitted.record),
            )?;
            let mut changes = admitted.changes;
            changes.extend(stop_changes);
            require_capacity(&state, self.channel(), &changes, 0)?;
            // 打断事务里的新输入同样是新接纳:选择与停止决定、输入记录同批提交。
            super::selection::stamp_admitted(&state, &mut changes, &mut admitted.record)?;
            let seq = state.journal.seq();
            if super::selection::skill_read_needed(&admitted.record)? {
                drop(state);
                super::selection::authorize_selected(self, &admitted.record)?;
                state = self.lock();
                if let Some(existing) = state.submissions.get(request_id).cloned() {
                    drop(state);
                    self.check("read")?;
                    return Ok(existing);
                }
                super::summary_resume::require_no_manual(&state)?;
                super::selection::skill_read_current(self, &state, seq)?;
            }
            let stopped_submission = apply_stop(&mut state, &changes, &discarded)?;
            let submission = Arc::new(Submission::new(request_id.to_owned()));
            state
                .submissions
                .insert(request_id.to_owned(), Arc::clone(&submission));
            (
                submission,
                stopped_submission,
                submission_view(&stopped_terminal, None),
            )
        };
        self.notify_waiters();
        crate::core::conversation::delegation::cancel_tasks(self, None);
        // 收尾与取消同形:被停的那一轮先收敛,新输入由随后那次提升启动。
        self.abandon(stopped, view).await?;
        Ok(submission)
    }

    /// 停止一条只是等待的 loop:没有轮要收尾,只保存调度结束事实并撤掉唤醒。
    ///
    /// 已停止的调度不再重复写;视图沿用该 session 最近一条输入的原结果,因为
    /// 取消的不是任何一轮的执行。首次接纳前没有输入,`scope=session`(含缺省)
    /// 仍持久化 `{stoppedAt, rounds:0}` 并回执会话停止,不造 input 或锚点。
    /// `scope=current-turn` 没有它可以停的轮——等待中的 loop 只有未来触发,
    /// 接纳前则什么都没有——因此与 interactive 没有开放 turn 时同码拒绝,
    /// 而不是顺手把调度停掉,这次拒绝零写入。
    fn stop_idle_loop(&self, state: &mut SessionState, scope: CancelScope) -> Result<Value> {
        let Some(record) = state.last_input().cloned() else {
            if scope != CancelScope::Session {
                return Err(Error::new("nothing-to-cancel", 409));
            }
            loop_session::commit_unadmitted_stop(state)?;
            return Ok(json!({
                "sessionId": self.session_id(),
                "status": "stopped",
                "cancelRequested": true,
            }));
        };
        if scope != CancelScope::Session {
            return Err(Error::new("nothing-to-cancel", 409));
        }
        let changes = loop_session::stop_changes(state);
        if !changes.is_empty() {
            state.append(&changes)?;
            state.apply(&changes);
        }
        Ok(submission_view(&record, None))
    }

    /// 落 blocked 检查点:授权当前无法确认时保持可恢复状态,与 failed 分离。
    ///
    /// blocked 不重置原期限或额度;interactive 把它写在 turn 上——turn 仍
    /// 占住槽位,队列原地等待,显式取消仍可提交停止决定(通用取消)。其他
    /// kind 的输入就是自己的处理记录,blocked 写在输入上。
    pub(crate) fn block_input(
        &self,
        submission: &Submission,
        request_id: &str,
        code: &str,
    ) -> Result<()> {
        if self.channel().is_interactive() {
            return self.block_turn(submission, request_id, code);
        }
        let Some(record) = self.record(request_id) else {
            return Err(Error::new("corrupt-session", 503));
        };
        let blocked = settled_as(&record, "blocked", Some(code));
        self.publish_terminal(submission, request_id, blocked)
    }

    /// 把 blocked 检查点持久在 turn 上;blocked 不是失败。
    ///
    /// turn 已不在 running 时这次检查点是空操作:终态或停止决定已经赢了。
    fn block_turn(&self, submission: &Submission, request_id: &str, code: &str) -> Result<()> {
        let mut state = self.lock();
        let record = state
            .input(request_id)
            .cloned()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
        let Some(current) = state.turns.get(&turn).cloned() else {
            return Ok(());
        };
        if current["status"] != "running" {
            return Ok(());
        }
        let mut blocked = current;
        blocked["status"] = json!("blocked");
        blocked["code"] = json!(code);
        blocked["blockedAt"] = json!(now());
        let changes = [change(turn_id(&turn), blocked.clone())];
        state.append(&changes)?;
        state.apply(&changes);
        super::steer::publish_turn(&state, &turn);
        submission.finish(submission_view(&record, Some(&blocked)));
        Ok(())
    }

    /// 持久化一条 attempt 记录;已保存停止决定或已收尾时不写入并返回 false。
    ///
    /// attempt 先以 `pending` 登记再派发,终态记录在同一个日志 id 下替换它:
    /// 调用中途崩溃留下的是真实事实,不是不可见的模型调用。停止或已收尾的
    /// 输入同时拒绝登记与补全。日志键是 `attempt:<reference>:<number>`
    /// (A13-P1),序号取记录自身的 `number` 字段,同一 reference 的不同次尝试
    /// 靠它区分。原 state helper 冻结计量且拒绝覆盖已有终态。
    /// ordinary succeeded 还与 close 的 begin_close 竞争同一次 state 锁:
    /// 关闭先行就返回 false，pending/failed 与 stop-unknown 收束仍走原路径。
    pub(crate) fn record_attempt(
        &self,
        request_id: &str,
        reference: &str,
        attempt: &Value,
    ) -> Result<bool> {
        let mut state = self.lock();
        if self.closing() && attempt["status"] == "succeeded" {
            return Ok(false);
        }
        state.record_attempt(request_id, reference, attempt)
    }

    /// 将当前记录中符合归属的 pending attempts 一次性记为未知;输入事实不受影响。
    ///
    /// `Some(request_id)` 用于 abandon,只选择 `request:<ref>.owner.submissionId`
    /// 与该输入相同的 pending attempt;`None` 用于 close,选择全 session。选择、
    /// 单批 append 与镜像采用都在同一 SessionState 锁内。append 失败时不 apply
    /// 候选,也不部分结算。
    pub(crate) fn record_stop_unknown(&self, request_id: Option<&str>) -> Result<()> {
        let mut state = self.lock();
        let changes = stop_unknown_changes(&state.journal, request_id)?;
        if !changes.is_empty() {
            state.append_observed_attempts(&changes)?;
            state.apply(&changes);
        }
        Ok(())
    }

    /// 等待本 session 停稳:没有未收尾的已提交事实时才返回。
    ///
    /// 判据是 rewind 与 safePoints 已经在用的同一份
    /// [`open_work_of`](super::read::open_work_of)(含 `closing`),本入口是它的
    /// 第三个消费者而不是第二个状态所有者:它不建持久 idle 事实、不建等待方
    /// 清单、不追加日志、不派发模型或工具、也不恢复任何输入。每轮都在任务结算
    /// 之后**重数**已提交事实,而不是相信启动本次等待的那次快照。
    ///
    /// 两个出口:计数归零即停稳;计数非零但已没有在跑的驱动任务即返回。后者的
    /// 事实都是已提交的、无人会再收尾的:blocked 检查点(唤醒它是 `recover` 的
    /// 职责)、已开始的关闭,以及被放弃的迟到调用留下的孤儿 pending attempt
    /// (本地收尾已保存,`open_work_of` 的活输入守卫已把它排除在计数外)。缺了
    /// 这个出口,等待会在没有任务可等时反复重数同一个非零计数。
    ///
    /// 等待形态与 [`Session::cancel`] 和 [`Session::close`] 同族:直接
    /// `join()` 已登记且未结算的驱动任务,不加超时上界。Rust 侧的取消保证不靠
    /// 上界——每次派发都在 `tokio::select!` 里带
    /// [`Submission::cancelled`](super::submission::Submission) 分支,取消信号
    /// 一到即丢弃流,驱动任务随即结算;上界在 Python/TS 是替代这一保证的手段,
    /// 这里重复一遍只会让"等过界返回"与"真停稳"两个状态无法区分。
    pub async fn when_idle(self: &Arc<Self>) -> Result<()> {
        // 入口一次 read 三态:忙/闲事实向调用方暴露,属「另一主体查询 session
        // 不得泄露」的范围;等待本身保持既有零写入语义(design-f12 D2)。
        self.check("read")?;
        loop {
            // 每轮先让出一次:计数与 join 之间若有非零却无任务的形态,这个循环
            // 就是纯计算,占住 worker 不放(python `idle.when_idle` 同样每轮
            // 让出,理由同为"调用方仍可取消它")。让出点让 abort 与 `select!`
            // 的另一支有机会在轮间生效。
            tokio::task::yield_now().await;
            if !open_work_of(&self.lock(), self.closing()).has_open_work() {
                return Ok(());
            }
            // 仍登记为 DRIVING 的驱动任务就是此刻真在跑的工作:它的 turn 或输入
            // 还开着,所以等它们结算后重数。已在重放输入上收尾的句柄没有任务,
            // 不参与等待。
            let driving = self.driving_submissions();
            if driving.is_empty() {
                return Ok(());
            }
            for submission in driving {
                submission.join().await;
            }
        }
    }

    /// 仍登记为驱动中(未结算)的提交句柄。
    ///
    /// 取消或关闭之后这些句柄仍留在 `state.submissions` 里(重试取消要沿用同一
    /// 个句柄),所以"有句柄"不等于"有任务在跑",判据必须是驱动状态本身。
    fn driving_submissions(&self) -> Vec<Arc<Submission>> {
        let state = self.lock();
        let mut driving: Vec<Arc<Submission>> = state
            .submissions
            .values()
            .filter(|submission| submission.is_driving())
            .cloned()
            .collect();
        if let Some(manual) = state.manual_driver.as_ref().filter(|d| d.is_driving()) {
            driving.push(Arc::clone(manual));
        }
        driving
    }

    /// 关闭这一个 session：取消在途执行并等待结算，再关闭 Journal。
    ///
    /// 服务和其他 session 继续运行。这不是 [`Session::cancel`]：不写停止裁决，
    /// 也不把已提交输入改成终态。也不是
    /// [`AgentServer::delete_session`](crate::AgentServer::delete_session)：
    /// 不删除日志或 artifact，已提交结果留在文件里，释放卷之后重新
    /// `open_session` 同一 id 仍能读到。更不是
    /// [`AgentServer::close`](crate::AgentServer::close)：那个入口按值消耗整个服务。
    ///
    /// 本句柄在关闭后拒绝再读写，返回 `session-closed`。排队输入从未开始执行，
    /// 因此不需要收尾。委派 child 的驱动任务先协作取消并 abort。关闭的 child
    /// 清理只启动一次：句柄放进 session 持有的 future，在 100ms 窗口内并发
    /// 结算。这次关闭、并发的另一次关闭，以及丢掉前一个关闭 future 之后才到来
    /// 的关闭，都轮询并等到这次清理结束。超界可放弃仍在同步回调中的任务；
    /// closing/原 invocation 与 Journal 关闭守卫阻止其迟到采用。
    ///
    /// 关闭先立起 `closing` 闸门：结算中的调查因此只做有限的本地收尾，不再提交
    /// 候选或 workflow 终态——否则会留下"父调查已 completed 而 child 仍 working"
    /// 的重放形态，把一次关闭变成不可恢复的会话损坏。同一句柄上的再次关闭，
    /// 以及与 `AgentServer::close` 并发的另一次关闭，走的仍是这段步骤；提交锁
    /// 把写账串起来，Journal 句柄重复关闭是空操作。
    pub async fn close(&self) {
        let submissions: Vec<Arc<Submission>> = {
            // 与定时接纳竞争同一把最终提交锁:关闭先行时不得再 initial,
            // 接纳先行时其驱动任务已经登记,本次快照不会漏等。
            let mut state = self.lock();
            self.begin_close();
            // 关闭从开始就使已有观察失效:不先泄露排队的终态,也不等业务 join。
            state.end_observers();
            state.cancel_timer();
            let mut all: Vec<Arc<Submission>> = state.submissions.values().cloned().collect();
            if let Some(manual) = state.manual_driver.clone() {
                all.push(manual);
            }
            all
        };
        // 收尾期间结算的轮次可能又装上唤醒,因此关日志前再撤一次。
        crate::core::conversation::delegation::cancel_tasks(self, None);
        self.notify_waiters();
        for submission in &submissions {
            submission.cancel();
        }
        for submission in &submissions {
            submission.join().await;
        }
        crate::core::conversation::delegation::join_tasks(self).await;
        let _ = self.record_stop_unknown(None);
        self.lock().cancel_timer();
        self.lock().journal.close();
    }
}

/// 已提交 current 是分支身份的唯一来源,不另保存取消状态。
fn cancel_branch(state: &SessionState) -> Result<&str> {
    state
        .journal
        .records()
        .get(timeline::CURRENT_KEY)
        .and_then(|current| current["branchId"].as_str())
        .ok_or_else(|| Error::new("corrupt-session", 503))
}

pub(super) fn require_cancel_branch(state: &SessionState, expected: Option<&str>) -> Result<()> {
    if let Some(expected) = expected {
        if cancel_branch(state)? != expected {
            return Err(Error::new("stale-branch", 409));
        }
    }
    Ok(())
}

/// 只选目标分支自己接纳的输入;新空分支不借祖先终态充当取消回执。
fn branch_cancel_target(state: &SessionState, branch: &str) -> Option<Value> {
    if let Some(record) = state
        .active
        .as_deref()
        .and_then(|request_id| state.input(request_id))
        .filter(|record| record["branchId"] == branch)
    {
        return Some(record.clone());
    }
    let inputs = state
        .order
        .iter()
        .filter_map(|request_id| state.input(request_id))
        .filter(|record| record["branchId"] == branch);
    if state.interactive() {
        let included = inputs
            .filter(|record| matches!(record["status"].as_str(), Some("accepted" | "included")));
        included
            .clone()
            .find(|record| {
                record["turnId"]
                    .as_str()
                    .and_then(|turn| state.turns.get(turn))
                    .is_some_and(|turn| {
                        OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
                    })
            })
            .or_else(|| included.rev().find(|record| record["turnId"].is_string()))
            .cloned()
    } else {
        inputs.last().cloned()
    }
}

/// 在已持有锁的状态里组装一次停止批,不提交。
///
/// `keep` 与 `pending` 描述这次提交**留下**的队列:它不得丢弃的 id,以及同一批
/// 才接纳、投影里还没有的记录。没有队列的 kind(workflow/loop)不受两者影响。
/// 目标 turn 已不开放时 [`stage_cancel`] 报 `nothing-to-cancel`,此时什么都还没
/// 提交。
fn stage_stop(
    state: &SessionState,
    record: &Value,
    scope: CancelScope,
    queue: QueueChoice,
    keep: Option<&str>,
    pending: &[Value],
) -> Result<(Vec<Value>, Value, Vec<Discarded>)> {
    if state.kind.is_flow() {
        let (changes, stopped) = workflow::stage_cancel(state, record, scope)?;
        return Ok((changes, stopped, Vec::new()));
    }
    stage_cancel(state, record, queue, keep, pending)
}

/// 提交一段已组装的停止批、镜像它的后果,并返回被停输入的提交句柄。
///
/// 必须先经 [`stage_stop`] 组装:`stop` 记录是唯一能给出被停 id 的依据,而它只
/// 存在于这批里。返回句柄而不由调用方按 id 再查一次,是因为两个入口都可能把
/// 接纳批并进同一批,句柄表在 append 之后才含新输入——在同一次借用里取它,就不
/// 必让调用方再猜一次"现在该查哪张表"。
///
/// append 失败即返回:没有落盘的事实不该被镜像,调用方也就没有提交可言。
fn apply_stop(
    state: &mut SessionState,
    changes: &[Value],
    discarded: &[Discarded],
) -> Result<Arc<Submission>> {
    let request_id = changes
        .iter()
        .find(|change| change["id"] == "stop")
        .and_then(|change| change["value"]["requestId"].as_str())
        .unwrap_or_default()
        .to_owned();
    let point_kind = state.interactive().then_some("interactive-turn");
    state.append_with_point(changes, point_kind)?;
    state.apply(changes);
    for change in changes {
        if change["id"] == "stop" {
            state.stop = Some(change["value"].clone());
        }
    }
    if state.interactive() || state.kind.is_flow() {
        state.active = None;
    }
    publish_discards(state, discarded);
    if state.interactive() {
        if let Some(turn) = state
            .input(&request_id)
            .and_then(|input| input["turnId"].as_str())
        {
            super::steer::publish_turn(state, turn);
        }
    }
    // 每个已接纳 input 都登记过提交句柄,同批之后必然可取。
    Ok(state
        .submissions
        .get(&request_id)
        .cloned()
        .expect("accepted input has a registered submission"))
}

/// 一个候选目标是否还持有本入口可以打断的开放 turn。
///
/// 这是打断并发送的退化闸门:没有目标、目标没有 turn、目标的 turn 已闭合都表示
/// 会话空闲,于是入口退化为纯接纳,而不写一条什么也不点名的停止决定。它读 turn
/// 自己的已提交状态——与停止路径守卫的同一份 `OPEN_TURNS` 词汇——而不在后面再
/// 维护一套"开放"的概念;`blocked` 检查点仍占住槽位,因此也算开放。
fn has_open_turn(state: &SessionState, record: Option<&Value>) -> bool {
    record
        .and_then(|record| record["turnId"].as_str())
        .and_then(|turn| state.turns.get(turn))
        .is_some_and(|turn| OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default()))
}

/// From the authoritative attempt forms, collect pending records owned by the stopped input.
/// The caller holds SessionState's lock across selection, append, and mirror adoption.
fn stop_unknown_changes(journal: &Journal, request_id: Option<&str>) -> Result<Vec<Value>> {
    let records = journal.records();
    select_attempts(records, journal.order())?
        .into_iter()
        .filter(|attempt| attempt.value["status"] == "pending")
        .filter(|attempt| {
            !records.contains_key(&format!(
                "interrupt:{}:{}",
                attempt.request_reference, attempt.number
            ))
        })
        .filter(|attempt| {
            let request = records.get(&format!("request:{}", attempt.request_reference));
            let owner = request.and_then(|record| record["owner"]["submissionId"].as_str());
            request_id.is_none_or(|request_id| owner == Some(request_id))
        })
        .map(|attempt| {
            Ok(change(
                attempt.id.to_owned(),
                crate::core::model::stopped_unknown_attempt(attempt.value),
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::{Value, json};
    use tempfile::tempdir;

    use super::{Journal, stop_unknown_changes};

    fn legacy_attempt(reference: &str, status: &str, number: u64) -> Value {
        let mut record = attempt(reference, status, number);
        record["id"] = json!(format!("attempt:{reference}"));
        record
    }

    fn seeded(path: &Path, batches: &[Value]) -> Journal {
        let mut journal = Journal::open(path).unwrap();
        for batch in batches {
            journal.append(std::slice::from_ref(batch)).unwrap();
        }
        journal
    }

    fn request(reference: &str, owner: &str) -> Value {
        request_with_purpose(reference, owner, "answer")
    }

    fn request_with_purpose(reference: &str, owner: &str, purpose: &str) -> Value {
        json!({"id": format!("request:{reference}"), "value": {
            "purpose": purpose,
            "owner": {"submissionId": owner}
        }})
    }

    fn attempt(reference: &str, status: &str, number: u64) -> Value {
        json!({"id": format!("attempt:{reference}:{number}"), "value": {
            "number": number,
            "status": status,
            "startedAt": "2026-01-01T00:00:00Z",
            "usage": {"inputTokens": 4},
            "finalFields": {"preserve": true}
        }})
    }

    #[test]
    fn legacy_pending_attempt_is_closed_under_its_original_key() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request("legacy-ref", "input-a"),
                legacy_attempt("legacy-ref", "pending", 3),
            ],
        );

        let selected = super::select_attempts(journal.records(), journal.order()).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id, "attempt:legacy-ref");
        assert_eq!(selected[0].request_reference, "legacy-ref");
        assert_eq!(selected[0].number, 3);
        let changes = stop_unknown_changes(&journal, Some("input-a")).unwrap();
        assert_eq!(changes[0]["id"], "attempt:legacy-ref");
        assert_eq!(changes[0]["value"]["status"], "failed");
    }

    #[test]
    fn suffixed_form_arbitrates_each_logical_attempt_and_preserves_distinct_numbers() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request("new-terminal", "input-a"),
                legacy_attempt("new-terminal", "pending", 1),
                attempt("new-terminal", "succeeded", 1),
                request("new-pending", "input-a"),
                legacy_attempt("new-pending", "succeeded", 1),
                attempt("new-pending", "pending", 1),
                request("same-terminal", "input-a"),
                legacy_attempt("same-terminal", "failed", 1),
                attempt("same-terminal", "failed", 1),
                request("many", "input-a"),
                legacy_attempt("many", "pending", 1),
                attempt("many", "pending", 2),
                request("other", "input-b"),
                legacy_attempt("other", "pending", 1),
                request_with_purpose("summary-job", "input-a", "summary"),
                attempt("summary-job", "pending", 1),
                json!({"id": "summary:input-a", "value": {"status": "pending", "number": 1}}),
            ],
        );

        let selected = super::select_attempts(journal.records(), journal.order()).unwrap();
        assert_eq!(selected.len(), 7);
        for reference in ["new-terminal", "new-pending", "same-terminal"] {
            let chosen = selected
                .iter()
                .find(|attempt| attempt.request_reference == reference)
                .unwrap();
            assert_eq!(chosen.id, format!("attempt:{reference}:1"));
        }
        assert!(selected.iter().any(|attempt| {
            attempt.request_reference == "many"
                && attempt.number == 1
                && attempt.id == "attempt:many"
        }));
        assert!(selected.iter().any(|attempt| {
            attempt.request_reference == "many"
                && attempt.number == 2
                && attempt.id == "attempt:many:2"
        }));
        let changes = stop_unknown_changes(&journal, Some("input-a")).unwrap();
        let ids: Vec<_> = changes
            .iter()
            .map(|change| change["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            [
                "attempt:new-pending:1",
                "attempt:many",
                "attempt:many:2",
                "attempt:summary-job:1",
            ]
        );
        assert!(!ids.contains(&"attempt:new-terminal"));
        assert!(!ids.contains(&"attempt:same-terminal"));
    }

    #[test]
    fn conflicting_terminal_forms_and_mismatched_suffix_are_corrupt() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                legacy_attempt("conflict", "succeeded", 1),
                attempt("conflict", "failed", 1),
            ],
        );
        assert_eq!(
            super::select_attempts(journal.records(), journal.order())
                .unwrap_err()
                .code,
            "corrupt-session"
        );

        let other = seeded(
            &directory.path().join("other.jsonl"),
            &[json!({"id": "attempt:bad:2", "value": {"number": 1, "status": "pending"}})],
        );
        assert_eq!(
            super::select_attempts(other.records(), other.order())
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }

    #[test]
    fn stop_settles_every_pending_attempt_owned_by_the_input() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request("first", "input-a"),
                attempt("first", "pending", 1),
                request("second", "input-a"),
                attempt("second", "pending", 1),
                request("settled", "input-a"),
                attempt("settled", "succeeded", 1),
                request("other", "input-b"),
                attempt("other", "pending", 1),
            ],
        );

        let changes = stop_unknown_changes(&journal, Some("input-a")).unwrap();
        let ids: Vec<_> = changes
            .iter()
            .map(|change| change["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["attempt:first:1", "attempt:second:1"]);
        for change in changes {
            let value = &change["value"];
            assert_eq!(value["status"], "failed");
            assert_eq!(value["error"]["code"], "stop-unknown");
            assert_eq!(value["number"], 1);
            assert_eq!(value["startedAt"], "2026-01-01T00:00:00Z");
            assert_eq!(value["usage"]["inputTokens"], 4);
            assert_eq!(value["finalFields"]["preserve"], true);
        }
    }

    #[test]
    fn session_close_selects_all_pending_owners_and_does_not_backtrack_over_settled() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request("earlier", "input-a"),
                attempt("earlier", "pending", 1),
                request("later", "input-b"),
                attempt("later", "succeeded", 1),
            ],
        );

        let changes = stop_unknown_changes(&journal, None).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["id"], "attempt:earlier:1");
    }

    #[test]
    fn journal_append_rejection_adopts_no_stop_unknown_changes() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(path).unwrap();
        let oversized = json!({
            "id": "attempt:large:1",
            "value": {
                "number": 1,
                "status": "pending",
                "startedAt": "x",
                "payload": "x".repeat(1_048_400)
            }
        });
        journal.append(&[oversized]).unwrap();
        journal.append(&[request("large", "input-a")]).unwrap();
        let before = journal.records().clone();
        let changes = stop_unknown_changes(&journal, Some("input-a")).unwrap();

        assert_eq!(changes.len(), 1);
        assert_eq!(
            journal.append(&changes).unwrap_err().code,
            "record-too-large"
        );
        assert_eq!(journal.records(), &before);
    }
}
