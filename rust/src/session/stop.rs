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
                None => (Self::stop_idle_loop(&mut state, scope)?, None),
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
    /// 顺序负载:写账取的是 journal 首插序里最新的一条 attempt,先启动队首会让
    /// 新 turn 自己的 attempt 顶到最前面,被停的那条从此没有任何人收尾,永远留在
    /// pending。`queue=discard` 仍可能留下 fallback steer，收尾后总是尝试原 FIFO。
    async fn abandon(self: &Arc<Self>, submission: Arc<Submission>, view: Value) -> Result<()> {
        submission.finish(view);
        submission.cancel();
        submission.join().await;
        self.record_stop_unknown();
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
        let existing = { self.lock().submissions.contains_key(request_id) };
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
            let admitted = match branch.as_deref() {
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
    /// 取消的不是任何一轮的执行。`scope=current-turn` 没有它可以停的轮——等待
    /// 中的 loop 只有未来触发——因此与 interactive 没有开放 turn 时同码拒绝,
    /// 而不是顺手把调度停掉。
    fn stop_idle_loop(state: &mut SessionState, scope: CancelScope) -> Result<Value> {
        let record = state
            .last_input()
            .cloned()
            .ok_or_else(|| Error::new("nothing-to-cancel", 409))?;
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
    /// (A13-P1),序号取记录自身的 `number` 字段——现在恒为 1,同一 reference
    /// 的不同次尝试靠它区分,重试聚合不会静默少计。
    pub(crate) fn record_attempt(
        &self,
        request_id: &str,
        reference: &str,
        attempt: &Value,
    ) -> Result<bool> {
        let mut state = self.lock();
        if state.settled_for(request_id) {
            return Ok(false);
        }
        state
            .append(&[change(
                format!("attempt:{reference}:{}", attempt["number"]),
                attempt.clone(),
            )])
            .map(|_| true)
    }

    /// 把被放弃的 pending attempt 的结果记为未知;输入事实不受影响。
    ///
    /// cancel/close 在等待上限后停止等待:被放弃的模型调用不能永远 pending,
    /// 输入保持它已保存的决定(或可恢复检查点),只有 attempt 的结果记为未知。
    pub(crate) fn record_stop_unknown(&self) {
        // BTreeMap 只有字典序,而 attempt 键的字典序与接纳时间序无关;多个
        // pending attempt 共存时按字典序会选错对象。
        let pending = {
            let state = self.lock();
            latest_pending_attempt(&state.journal)
        };
        let Some((id, attempt)) = pending else {
            return;
        };
        let _ = self.append(&[change(
            id,
            crate::core::model::stopped_unknown_attempt(&attempt),
        )]);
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
    pub async fn when_idle(self: &Arc<Self>) {
        loop {
            // 每轮先让出一次:计数与 join 之间若有非零却无任务的形态,这个循环
            // 就是纯计算,占住 worker 不放(python `idle.when_idle` 同样每轮
            // 让出,理由同为"调用方仍可取消它")。让出点让 abort 与 `select!`
            // 的另一支有机会在轮间生效。
            tokio::task::yield_now().await;
            if !open_work_of(&self.lock(), self.closing()).has_open_work() {
                return;
            }
            // 仍登记为 DRIVING 的驱动任务就是此刻真在跑的工作:它的 turn 或输入
            // 还开着,所以等它们结算后重数。已在重放输入上收尾的句柄没有任务,
            // 不参与等待。
            let driving = self.driving_submissions();
            if driving.is_empty() {
                return;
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
        state
            .submissions
            .values()
            .filter(|submission| submission.is_driving())
            .cloned()
            .collect()
    }

    /// 关闭本 session:取消在途执行并等待结算,再关闭 Journal。
    ///
    /// 关闭保留可恢复检查点:不是业务取消,不写停止裁决或终态记录;之后追加
    /// 返回 `session-closed`。排队输入从未开始执行,因此不需要收尾。委派 child
    /// 的驱动任务先协作取消并 abort,再等待结算,保证 Journal 关闭时没有在途
    /// 写入者。
    ///
    /// 关闭先立起 `closing` 闸门:结算中的调查因此只做有限的本地收尾,不再提交
    /// 候选或 workflow 终态——否则会留下"父调查已 completed 而 child 仍 working"
    /// 的重放形态,把一次关闭变成不可恢复的会话损坏。
    pub(crate) async fn close(&self) {
        let submissions: Vec<Arc<Submission>> = {
            // 与定时接纳竞争同一把最终提交锁:关闭先行时不得再 initial,
            // 接纳先行时其驱动任务已经登记,本次快照不会漏等。
            let mut state = self.lock();
            self.begin_close();
            state.cancel_timer();
            state.submissions.values().cloned().collect()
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
        self.record_stop_unknown();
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

fn require_cancel_branch(state: &SessionState, expected: Option<&str>) -> Result<()> {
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
        inputs
            .clone()
            .find(|record| {
                record["turnId"]
                    .as_str()
                    .and_then(|turn| state.turns.get(turn))
                    .is_some_and(|turn| {
                        OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
                    })
            })
            .or_else(|| inputs.rev().find(|record| record["turnId"].is_string()))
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
        if let Some(turn) = state.input(&request_id).and_then(|input| input["turnId"].as_str()) {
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

/// journal 首插序中的最新 attempt 记录,仅当它仍是 pending。
/// attempt 键的字典序与接纳时间序无关;"最新"以 journal 维护的首插序为准
/// (重放序即文件序,键覆盖不改位),与 Python dict / TS Map 的插入序语义
/// 一致。逆序第一条 attempt 若已结算即没有 pending——不回溯更早的 attempt,
/// 已结算输入的迟到结果不会借此复活。
fn latest_pending_attempt(journal: &Journal) -> Option<(String, Value)> {
    let records = journal.records();
    for id in journal.order().iter().rev() {
        if !id.starts_with("attempt:") {
            continue;
        }
        return records
            .get(id)
            .filter(|value| value["status"] == "pending")
            .map(|value| (id.clone(), value.clone()));
    }
    None
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::{Value, json};
    use tempfile::tempdir;

    use super::{Journal, latest_pending_attempt};

    fn attempt(status: &str) -> Value {
        json!({"status": status})
    }

    /// 逐批追加生成 journal:每批一次提交,文件序即插入序。
    fn seeded(path: &Path, batches: &[Value]) -> Journal {
        let mut journal = Journal::open(path).unwrap();
        for batch in batches {
            journal.append(std::slice::from_ref(batch)).unwrap();
        }
        journal
    }

    /// 字典序与接纳序相反的反例:先接纳字典序最大的 reference,再接纳较小
    /// 的。"最新 pending"是最后一条插入的,不是字典序最大的一条;尾部的
    /// 非 attempt 记录被跳过。若仍按 BTreeMap 逆字典序选取,这里会选中
    /// `attempt:9d1f22aa:1`。
    #[test]
    fn latest_pending_attempt_follows_journal_order_not_lexicographic_order() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let journal = seeded(
            &path,
            &[
                json!({"id": "attempt:9d1f22aa:1", "value": attempt("pending")}),
                json!({"id": "attempt:5c2b11bb:1", "value": attempt("pending")}),
                json!({"id": "attempt:3a4c00cc:1", "value": attempt("pending")}),
                json!({"id": "input:9d1f22aa", "value": json!({"status": "accepted"})}),
            ],
        );

        let (id, value) = latest_pending_attempt(&journal).unwrap();
        assert_eq!(id, "attempt:3a4c00cc:1");
        assert_eq!(value["status"], "pending");

        // 冷重放按文件序重建同一接纳序:实时追加与冷重放给出同一选取。
        let replayed = Journal::open(&path).unwrap();
        assert_eq!(replayed.order(), journal.order());
        assert_eq!(
            latest_pending_attempt(&replayed).unwrap().0,
            "attempt:3a4c00cc:1"
        );
    }

    /// 最新 attempt 已结算即无 pending,不回溯更早的:更早的 pending 不该被
    /// 记成未知。字典序恰好还会先选中仍 pending 的 z,任何"任选一条
    /// pending"的实现都会在此出错。
    #[test]
    fn a_settled_newest_attempt_leaves_no_pending_without_backtracking() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                json!({"id": "attempt:9d1f22aa:1", "value": attempt("pending")}),
                json!({"id": "attempt:3a4c00cc:1", "value": attempt("completed")}),
            ],
        );

        assert!(latest_pending_attempt(&journal).is_none());
    }

    /// 同一 reference 的序号按接纳顺序共存:选取走 journal 序,落在最后
    /// 接纳的序号上。
    #[test]
    fn the_newest_attempt_of_one_reference_wins_across_its_numbers() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                json!({"id": "attempt:5c2b11bb:1", "value": attempt("pending")}),
                json!({"id": "attempt:5c2b11bb:2", "value": attempt("pending")}),
                json!({"id": "attempt:5c2b11bb:3", "value": attempt("pending")}),
            ],
        );

        assert_eq!(
            latest_pending_attempt(&journal).unwrap().0,
            "attempt:5c2b11bb:3"
        );
    }

    /// 覆写不改首插位:终态补全 `:1` 之后它仍排在 `:2` 之前,所以最新
    /// pending 是 `:2`。若按"最后写过"取序,已结算的 `:1` 会被错当最新,
    /// 停止收尾就会漏写未知结果。
    #[test]
    fn overwriting_a_key_keeps_its_first_journal_position() {
        let directory = tempdir().unwrap();
        let journal = seeded(
            &directory.path().join("session.jsonl"),
            &[
                json!({"id": "attempt:5c2b11bb:1", "value": attempt("pending")}),
                json!({"id": "attempt:5c2b11bb:2", "value": attempt("pending")}),
                json!({"id": "attempt:5c2b11bb:1", "value": attempt("completed")}),
            ],
        );

        let (id, value) = latest_pending_attempt(&journal).unwrap();
        assert_eq!(id, "attempt:5c2b11bb:2");
        assert_eq!(value["status"], "pending");
    }
}
