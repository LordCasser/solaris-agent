//! 已提交活动的观察：注册表、有界通知队列与逐项当前授权。
//!
//! Session 是这份观察的唯一所有者：注册表与通知队列都在 [`SessionState`] 的
//! 同一个提交锁内维护，Journal 继续只拥有物理批次与不可变版本，surface 只做纯
//! 投影。一条通知只保存原提交 `seq`、该批原序变更 id 与当时捕获的普通本地运行
//! 摘要；消费时用 Journal 已提交版本恢复那一版的完整物理 owner 与固定路径的
//! records/order，不把 records、order 或投影复制进队列。
//!
//! 通知不调用消费者、宿主授权或任何业务函数：成功追加后只入队并唤醒。投影失败、
//! 拒绝、Unknown 或关闭只结束受影响观察，已提交业务结果不变。drop 只释放本条
//! 观察，不取消业务、不追加记录、不留计时器。
//!
//! 缓冲耗尽与观察失败以 `slow-observer`/`observation-failed` 结束，统一携
//! `details:{constraint:"observation", lastCommitSeq}`：水位只在调用方真的拿到
//! 该项后前进，入队与出队都不算；从未交付时取注册快照的 `until_commit`。续订
//! 仍是 live edge，不重放已丢弃的增量。

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll};

use futures_util::Stream;
use futures_util::task::AtomicWaker;
use serde_json::{Map, Value, json};

use super::fact_read::MaterialRead;
use super::history::{HistorySnapshot, MessageQuery};
use super::state::SessionState;
use super::{Session, SessionKind};
use crate::core::surface::{ActivityRuntime, ToolEventCursor, activity_view, message_page};
use crate::errors::{Error, Result};

/// 每条观察可持有的通知数，含初始项与事件尚未交付完的当前项。
const MAX_NOTICES: usize = 32;
/// 每条观察在一次 input 状态交付中可保留的临时正文 UTF-8 字节：本次交付物化的
/// InputView 正文副本，加上材料读取保留的唯一 raw 与 decoded artifact 字节。
/// 与 Python/TypeScript 同口径，不叠加已交付的身份比较基线。
const MAX_BODY_BYTES: usize = 1024 * 1024;

/// 一次观察的声明范围。
///
/// 会话与真实对话观察使用 `conversation_id`；已提交输入观察固定原 `request_id`
/// 及注册时捕获的 birth branch。两个公开 scope 互斥。
#[derive(Default, Debug, Clone, Copy)]
pub struct WatchQuery<'a> {
    pub conversation_id: Option<&'a str>,
    pub request_id: Option<&'a str>,
}

/// 一条已注册的活动或输入观察：唯一可变借用串行推进，drop 即注销。
pub struct WatchStream {
    observer: Arc<Observer>,
    session: Weak<Session>,
}

/// 注册表成员：固定边界、有界队列与尚未完成的 poll。
pub(crate) struct Observer {
    // 队列单测直接构造 Observer 时使用；生产注册边界保存在 Queue。
    #[cfg(test)]
    #[allow(dead_code)]
    branch: Option<String>,
    /// 调用方声明的真实对话范围；同 key 的新生命周期不替换它。
    conversation: Option<String>,
    /// 固定输入范围；提交后的通知不能换成 current/其他轮输入。
    request_id: Option<String>,
    /// 注册时的固定 channel kind；interactive 输入的状态变化也发 snapshot。
    interactive: bool,
    #[cfg(test)]
    #[allow(dead_code)]
    owner: Value,
    queue: Mutex<Queue>,
    /// 尚未完成的 poll 的唤醒；只用标准 runtime 唤醒，不自建等待队列。
    waker: AtomicWaker,
}

#[derive(Clone)]
struct Registration {
    /// 注册时固定的所选路径；之后的 rewind 不改绑到新分支。
    branch: Option<String>,
    /// 注册时固定的完整已提交 owner：后来的物理 owner 不得顶替。
    owner: Value,
    /// 输入 key 首次写入时的 branchId；外层 None 表示注册时尚无该 input。
    input_birth_branch: Option<Option<Value>>,
}

enum NoticeRuntime {
    Activity(ActivityRuntime),
    Input(crate::core::surface::InputRuntime),
}

/// 一个被原终态 writer 持锁的观测句柄在 settle 之后的普通预览摘要。
///
/// publish 捕获运行摘要时不得对 writer 已持锁的句柄重复加锁(不可重入),
/// 改用这份副本:retained/blocks 已是 settle 之后的状态。
pub(crate) struct HeldPreview {
    pub(crate) identity: (String, u64),
    pub(crate) retained: bool,
    pub(crate) blocks: Option<Vec<Value>>,
}

/// 一条本地预览唤醒:不追加日志,也不是第二条总线。身份字段在入队时从
/// 已提交记录捕获一次,同一次折叠的每次交付携同一块身份;`main_answer`
/// 标记 interactive 输入观察可收的主对话回答,child、summary 与 ask 预览
/// 永远不进输入流。
#[derive(Clone)]
struct DeltaEvent {
    commit_seq: u64,
    session_id: String,
    conversation_id: Option<String>,
    turn_id: Option<String>,
    main_answer: bool,
    delta: Value,
}

impl DeltaEvent {
    /// 这次唤醒保留的草稿正文 UTF-8 字节,交付出队时释放。
    fn body_bytes(&self) -> usize {
        self.delta["text"].as_str().map(str::len).unwrap_or(0)
    }
}

/// 一条排队项:已提交通知或本地预览唤醒,按入队先后在同一队列推进。
enum QueueItem {
    Notice(Notice),
    Delta(DeltaEvent),
}

/// 一条已提交通知:只保留身份与普通运行摘要,不保留事实副本。
struct Notice {
    seq: u64,
    /// 该批原序变更 id；input 状态流也不按字典序重排。
    changed: Vec<String>,
    runtime: NoticeRuntime,
    /// 初始项交付 `snapshot`，之后按公开 InputView 变化交付状态事件。
    initial: bool,
    /// 入队即计价的排队正文 UTF-8 字节(活动通知的 partials 草稿)。
    body: usize,
}

#[derive(Clone, Copy)]
enum InputEvent {
    /// 该批 changed 选中的一条主 turn 消息；按物理 index 升序排在状态事件前。
    Message(u64),
    Snapshot,
    Progress,
    Result,
}

/// 一条 input 通知内的完整固定准备；同 seq 的状态/result 共用该批材料。
struct InputDelivery {
    owner: Value,
    physical: BTreeMap<String, Value>,
    prepared: super::inputs::PreparedInput,
    events: VecDeque<InputEvent>,
    terminal: bool,
    /// 当前 InputView 的 output/details 正文 UTF-8 JSON 字节，即本项交付
    /// 物化的一份临时正文副本。
    body_bytes: usize,
    /// 首个状态事件实际交付后成为下一通知的 JSON identity 基线。
    publish: Option<Value>,
}

struct DeliveredInput {
    value: Value,
    remainder: Option<InputDelivery>,
    publish: Option<Value>,
    terminal: bool,
}

/// 活动通知的活动项之后仍待交付的工具组：组内同 seq，额度到末项才释放。
struct ToolGroup {
    /// 该组唯一恢复的完整物理 owner；每个工具项交付前后各核一次。
    owner: Value,
    cursor: ToolEventCursor,
}

/// 一条观察的队列与结束状态，只由队列锁保护。
#[derive(Default)]
struct Queue {
    /// 初始通知入队前固定的 owner 与所选路径。
    registration: Option<Registration>,
    pending: VecDeque<QueueItem>,
    /// input 通知有 snapshot/progress 与 result 两项时保留同一当前准备。
    current: Option<InputDelivery>,
    /// 活动通知活动项已交付、工具项未交付完时保留该组；额度由 inflight 保持。
    tools: Option<ToolGroup>,
    /// 非 commitSeq 的上一个已交付 InputView，只用于 JSON 身份比较；它是
    /// 比较基线而不是正文保留，因此不计入上界。
    input_published: Option<Value>,
    /// 注册快照的 `until_commit`：从未交付任何一项时报告的水位。
    origin_commit: u64,
    /// 最后一次实际交付给调用方的提交边界；入队、出队都不推进。
    last_delivered: Option<u64>,
    /// 已出队、事件尚未交付完的那一条；它的额度到实际交付才释放。
    inflight: bool,
    /// 已出队但尚未交付完的通知的排队正文字节;整组交付完才释放。
    inflight_body: usize,
    /// 排队通知与预览 chunk 保留的草稿正文 UTF-8 字节(32 条额度之外的
    /// 1MiB 正文预算侧);出队或整组交付完逐项释放。
    draft_bytes: usize,
    /// 仍欠调用方一次的结束原因（关闭、溢出或本项失败）。
    ending: Option<Error>,
    ended: bool,
}

impl Queue {
    /// 结束本条观察：第一次的结束原因保留，未交付项全部丢弃。
    fn stop(&mut self, error: Option<Error>) {
        if !self.ended {
            let ending = error.map(|error| self.bounded(error));
            self.ending = ending;
        }
        self.ended = true;
        self.pending.clear();
        self.current = None;
        self.tools = None;
        self.input_published = None;
        self.inflight = false;
        self.inflight_body = 0;
        self.draft_bytes = 0;
    }

    /// `slow-observer` 与 `observation-failed` 统一携带交付水位；其他结束原因
    /// 原样保留。
    fn bounded(&self, error: Error) -> Error {
        if !matches!(error.code.as_str(), "slow-observer" | "observation-failed") {
            return error;
        }
        let marked = error.details.as_ref().is_some_and(|details| {
            details.get("constraint").and_then(Value::as_str) == Some("observation")
                && details
                    .get("lastCommitSeq")
                    .and_then(Value::as_u64)
                    .is_some()
        });
        if marked {
            error
        } else {
            self.bounded_error(&error.code)
        }
    }

    /// 本项预算或推进失败：水位是最后一次实际交付的提交边界，从未交付时
    /// 取注册快照的 `until_commit`，不把未交付项的 seq 当作水位。
    fn bounded_error(&self, code: &str) -> Error {
        let seq = self.last_delivered.unwrap_or(self.origin_commit);
        Error::new(code, 503).with_details(json!({
            "constraint": "observation",
            "lastCommitSeq": seq,
        }))
    }

    /// 只有调用方真的拿到该项后才推进；入队或出队都不是交付。
    fn note_delivered(&mut self, seq: u64) {
        if self.last_delivered.is_none_or(|last| seq > last) {
            self.last_delivered = Some(seq);
        }
    }

    /// 交付一次仍欠的结束原因；之后就是普通结束。
    fn take_end(&mut self) -> Option<Result<Value>> {
        self.pending.clear();
        self.current = None;
        self.tools = None;
        self.inflight = false;
        self.inflight_body = 0;
        self.draft_bytes = 0;
        self.ending.take().map(Err)
    }

    /// 释放当前组:额度与排队正文都到最后一项真的交付才释放。
    fn release_inflight(&mut self) {
        self.inflight = false;
        self.draft_bytes = self.draft_bytes.saturating_sub(self.inflight_body);
        self.inflight_body = 0;
    }
}

impl Session {
    /// 观察本 session 的已提交活动，或固定到一个原 requestId 的 InputView 状态。
    ///
    /// 注册与固定边界在同一次短 state 锁内完成：先登记，再固定初始 `seq`、
    /// 完整已提交 owner、scope 路径与同一时刻的普通运行摘要；这一段没有宿主回调。
    /// 初始授权在锁外、实际首次 poll 执行。活动流固定注册时的 current 分支；输入流
    /// 固定 requestId 和 birth branch，不随 current、rewind、steer 或后续 loop 轮改绑。
    /// 两个 scope 冲突及空对话为 `invalid-activity-scope`（400），requestId 沿
    /// `find_input` 校验。未知输入在初始基础 read 后为 `input-not-found`（404）。
    /// 关闭后为 `session-closed`（503）。
    pub fn watch(self: &Arc<Self>, query: WatchQuery<'_>) -> Result<WatchStream> {
        let mut state = self.lock();
        if self.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        if query.conversation_id.is_some() && query.request_id.is_some() {
            return Err(Error::new("invalid-activity-scope", 400));
        }
        if query.conversation_id == Some("") {
            return Err(Error::new("invalid-activity-scope", 400));
        }
        if let Some(request_id) = query.request_id {
            super::handle::validate_input(request_id, "watch")?;
        }
        let observer = Arc::new(Observer {
            #[cfg(test)]
            branch: None,
            conversation: query.conversation_id.map(str::to_owned),
            request_id: query.request_id.map(str::to_owned),
            interactive: state.kind == SessionKind::Interactive,
            #[cfg(test)]
            owner: Value::Null,
            queue: Mutex::new(Queue::default()),
            waker: AtomicWaker::new(),
        });
        let registered = Arc::downgrade(&observer);
        state.observers.push(registered.clone());

        // 先登记，再在同一 state 锁内固定初始边界；本段没有宿主回调或并发提交。
        let boundary = (|| {
            let owner = state
                .journal
                .versions("session", None)
                .pop()
                .ok_or_else(corrupt)?
                .1["owner"]
                .clone();
            if !owner.is_object() {
                return Err(corrupt());
            }
            let seq = state.journal.seq();
            let input_birth_branch = query.request_id.map(|request_id| {
                state
                    .journal
                    .versions(&format!("input:{request_id}"), Some(seq))
                    .first()
                    .and_then(|(_, input)| input.get("branchId").cloned())
            });
            let registration = Registration {
                branch: query
                    .request_id
                    .is_none()
                    .then(|| bound_branch(&state))
                    .flatten(),
                owner,
                input_birth_branch,
            };
            let runtime = match query.request_id {
                Some(_) => NoticeRuntime::Input(super::inputs::driving_runtime(&state)),
                None => NoticeRuntime::Activity(capture(&state, &[])?),
            };
            Ok((registration, seq, runtime))
        })();
        let (registration, seq, runtime) = match boundary {
            Ok(boundary) => boundary,
            Err(error) => {
                observer.finish(None);
                state
                    .observers
                    .retain(|candidate| !Weak::ptr_eq(candidate, &registered));
                return Err(error);
            }
        };
        {
            let mut queue = observer.lock();
            queue.registration = Some(registration);
            // 注册快照的提交边界：初始通知自己的 seq 也就是它的 until_commit。
            queue.origin_commit = seq;
        }
        observer.publish(Notice {
            seq,
            changed: Vec::new(),
            body: notice_body(&runtime),
            runtime,
            initial: true,
        });
        Ok(WatchStream {
            observer,
            session: Arc::downgrade(self),
        })
    }
}

impl Stream for WatchStream {
    type Item = Result<Value>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.observer.request_id.is_some() {
            return poll_input(this, context);
        }
        // 一通知一组事件：活动项加惰性工具项；额度到这组最后一项真的交付才释放。
        // delta 唤醒排进同一队列:已交付中的工具组先推进,再按入队先后取队首。
        let work = {
            let mut queue = this.observer.lock();
            if queue.ended {
                return Poll::Ready(queue.take_end());
            }
            if let Some(group) = queue.tools.take() {
                ActivityWork::Tools(group)
            } else if let Some(item) = queue.pending.pop_front() {
                match item {
                    // delta 的额度在出队时释放:载荷交付后即可丢弃。
                    QueueItem::Delta(delta) => {
                        queue.draft_bytes = queue.draft_bytes.saturating_sub(delta.body_bytes());
                        ActivityWork::Delta(delta)
                    }
                    QueueItem::Notice(notice) => {
                        queue.inflight = true;
                        queue.inflight_body = notice.body;
                        ActivityWork::Notice(notice)
                    }
                }
            } else {
                // 持队列锁注册唤醒：提交侧要么已在此前入队，要么在释放锁后唤醒
                // 本等待，通知因此不会丢。
                this.observer.waker.register(context.waker());
                return Poll::Pending;
            }
        };
        let Some(session) = this.session.upgrade() else {
            this.observer
                .finish(Some(Error::new("session-closed", 503)));
            return Poll::Ready(this.observer.lock().take_end());
        };
        // 宿主回调 panic 同样先结束本条观察：当前项被拒，失败只交付一次。
        let mut delivering = Delivering {
            observer: &this.observer,
            settled: false,
        };
        let built = match work {
            ActivityWork::Notice(notice) => deliver(&session, &this.observer, &notice),
            ActivityWork::Tools(group) => deliver_tool(&session, &this.observer, group),
            ActivityWork::Delta(delta) => {
                deliver_delta(&session, &this.observer, delta).map(|value| (value, None))
            }
        };
        let outcome = complete(&this.observer, built);
        delivering.settled = true;
        Poll::Ready(outcome)
    }
}

enum ActivityWork {
    Notice(Notice),
    Tools(ToolGroup),
    Delta(DeltaEvent),
}

enum InputWork {
    Notice(Notice, Option<Value>),
    Current(InputDelivery),
    Delta(DeltaEvent),
}

/// 输入通知按原提交 seq 重新准备；同一通知的多个状态事件逐项授权。
fn poll_input(this: &mut WatchStream, context: &mut Context<'_>) -> Poll<Option<Result<Value>>> {
    loop {
        let work = {
            let mut queue = this.observer.lock();
            if queue.ended {
                return Poll::Ready(queue.take_end());
            }
            if let Some(current) = queue.current.take() {
                InputWork::Current(current)
            } else if let Some(item) = queue.pending.pop_front() {
                match item {
                    // delta 的额度在出队时释放:载荷交付后即可丢弃。
                    QueueItem::Delta(delta) => {
                        queue.draft_bytes = queue.draft_bytes.saturating_sub(delta.body_bytes());
                        InputWork::Delta(delta)
                    }
                    QueueItem::Notice(notice) => {
                        queue.inflight = true;
                        queue.inflight_body = notice.body;
                        InputWork::Notice(notice, queue.input_published.clone())
                    }
                }
            } else {
                // 持队列锁注册唤醒：提交侧要么已在此前入队，要么在释放锁后唤醒
                // 本等待，通知因此不会丢。
                this.observer.waker.register(context.waker());
                return Poll::Pending;
            }
        };
        let Some(session) = this.session.upgrade() else {
            this.observer
                .finish(Some(Error::new("session-closed", 503)));
            return Poll::Ready(this.observer.lock().take_end());
        };
        let mut delivering = Delivering {
            observer: &this.observer,
            settled: false,
        };
        let outcome = match work {
            InputWork::Current(current) => complete_input(
                &this.observer,
                deliver_input_event(&session, &this.observer, current).map(Some),
            ),
            InputWork::Notice(notice, previous) => complete_input(
                &this.observer,
                prepare_input(&session, &this.observer, &notice, previous).and_then(|delivery| {
                    match delivery {
                        Some(delivery) => {
                            deliver_input_event(&session, &this.observer, delivery).map(Some)
                        }
                        None => Ok(None),
                    }
                }),
            ),
            // 一条实际纳入该主 turn 的主回答 chunk:在 delta 自己的提交边界
            // 重做准备并逐项授权,然后交付。
            InputWork::Delta(delta) => complete_delta(
                &this.observer,
                deliver_input_delta(&session, &this.observer, delta),
            ),
        };
        delivering.settled = true;
        if outcome.is_some() {
            return Poll::Ready(outcome);
        }
    }
}

/// delta 交付的收尾:额度已在出队时释放,失败只结束本条观察一次。
fn complete_delta(observer: &Observer, built: Result<Option<Value>>) -> Option<Result<Value>> {
    let mut queue = observer.lock();
    if queue.ended {
        return queue.take_end();
    }
    match built {
        Ok(Some(value)) => {
            queue.note_delivered(delivered_seq(&value));
            Some(Ok(value))
        }
        Ok(None) => None,
        Err(error) => {
            let error = queue.bounded(error);
            queue.stop(None);
            Some(Err(error))
        }
    }
}

fn prepare_input(
    session: &Arc<Session>,
    observer: &Observer,
    notice: &Notice,
    previous: Option<Value>,
) -> Result<Option<InputDelivery>> {
    let request_id = observer
        .request_id
        .as_deref()
        .expect("input observer has a fixed requestId");
    let runtime = match &notice.runtime {
        NoticeRuntime::Input(runtime) => runtime,
        NoticeRuntime::Activity(_) => return Err(corrupt()),
    };
    let registration = observer.registration();
    let (owner, physical, prepared) = {
        let state = session.lock();
        if session.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        // Complete physical snapshot and original input preparation both use the
        // notification's own seq; no public find_input recaptures current state.
        let physical = state.journal.snapshot(None, Some(notice.seq));
        let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
        if registration.owner != owner {
            return Err(Error::new("forbidden", 403));
        }
        let prepared = fixed_birth_branch(
            &state,
            notice.seq,
            request_id,
            registration.input_birth_branch.as_ref(),
        )
        .and_then(|()| {
            super::inputs::prepare(
                session, &state, &physical, notice.seq, request_id, runtime, &owner,
            )
        });
        (owner, physical, prepared)
    };
    qualify_input_read(session, observer, &owner)?;
    let prepared = prepared?;
    let Some(view) = prepared.value.as_ref() else {
        return Err(Error::new("input-not-found", 404));
    };
    let mut public = view.clone();
    let fields = public.as_object_mut().ok_or_else(corrupt)?;
    fields.remove("commitSeq");
    let changed = notice.initial
        || previous
            .as_ref()
            .is_none_or(|last| !same_json(last, &public));
    let body_bytes = input_body_bytes(view)?;
    let terminal = is_terminal_input(view);
    // 该批先交主 turn 消息（物理 index 升序），再交状态事件；有消息而状态未
    // 变时也补一个同 seq snapshot，显式清除上一条 partial。
    let messages = select_messages(&notice.changed, &physical, &prepared);
    let mut events = VecDeque::new();
    for index in messages {
        events.push_back(InputEvent::Message(index));
    }
    if changed || !events.is_empty() {
        events.push_back(if notice.initial || observer.interactive {
            InputEvent::Snapshot
        } else {
            InputEvent::Progress
        });
    }
    if terminal {
        events.push_back(InputEvent::Result);
    }
    if events.is_empty() {
        return Ok(None);
    }
    Ok(Some(InputDelivery {
        owner,
        physical,
        prepared,
        events,
        terminal,
        body_bytes,
        publish: changed.then_some(public),
    }))
}

/// 该通知 changed ids 选中的主 turn 消息，物理 index 升序。
///
/// 只选原捕获路径主 conversation 的 `message:<cid>:<index>`：注册前历史不在
/// changed 中因此不重放；消息必须仍是该路径的已提交版本（与完整物理快照一致，
/// 兄弟分支的同 id 版本被排除）且归属本输入的 turn。私有前缀、child/调查/
/// 委派会话、别的 turn 都不交付。
fn select_messages(
    changed: &[String],
    physical: &BTreeMap<String, Value>,
    prepared: &super::inputs::PreparedInput,
) -> Vec<u64> {
    let Some(context) = prepared.messages.as_ref() else {
        return Vec::new();
    };
    let Some(turn) = prepared
        .value
        .as_ref()
        .and_then(|view| view["turnId"].as_str())
    else {
        return Vec::new();
    };
    let prefix = format!("message:{}:", context.conversation);
    let mut indexes = Vec::new();
    for key in changed {
        let Some(position) = key.strip_prefix(&prefix) else {
            continue;
        };
        if position.is_empty() || !position.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let Ok(index) = position.parse::<u64>() else {
            continue;
        };
        if index == 0 || indexes.contains(&index) {
            continue;
        }
        let Some(message) = context.view.records.get(key) else {
            continue;
        };
        if message.get("index").and_then(Value::as_u64) != Some(index)
            || physical.get(key) != Some(message)
            || message["turnId"].as_str() != Some(turn)
            || !public_turn_message(message)
        {
            continue;
        }
        indexes.push(index);
    }
    indexes.sort_unstable();
    indexes
}

fn input_body_bytes(input: &Value) -> Result<usize> {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.checked_add(bytes.len()).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::Other, "JSON byte count overflow")
            })?;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let bodies = [
        input.get("output"),
        input
            .get("progress")
            .and_then(|progress| progress.get("details")),
        input.get("error").and_then(|error| error.get("details")),
    ];
    let mut total = 0usize;
    for body in bodies.into_iter().flatten() {
        let mut counter = Counter(0);
        serde_json::to_writer(&mut counter, body).map_err(|_| corrupt())?;
        total = total
            .checked_add(counter.0)
            .ok_or_else(|| Error::new("slow-observer", 503))?;
    }
    Ok(total)
}

fn fixed_birth_branch(
    state: &SessionState,
    seq: u64,
    request_id: &str,
    fixed: Option<&Option<Value>>,
) -> Result<()> {
    let Some(fixed) = fixed else {
        // The input did not exist at registration. Its initial notice retains
        // that absence and will report input-not-found after the base read.
        return Ok(());
    };
    let actual = state
        .journal
        .versions(&format!("input:{request_id}"), Some(seq))
        .first()
        .and_then(|(_, input)| input.get("branchId").cloned());
    if actual.as_ref() != fixed.as_ref() {
        return Err(corrupt());
    }
    Ok(())
}

fn qualify_input_read(session: &Arc<Session>, observer: &Observer, owner: &Value) -> Result<()> {
    observer.require_open()?;
    if observer.registration().owner != *owner {
        return Err(Error::new("forbidden", 403));
    }
    let decision = session.authorize_metadata_read(owner);
    observer.require_open()?;
    decision
}

fn deliver_input_event(
    session: &Arc<Session>,
    observer: &Observer,
    mut delivery: InputDelivery,
) -> Result<DeliveredInput> {
    observer.require_open()?;
    if observer.registration().owner != delivery.owner {
        return Err(Error::new("forbidden", 403));
    }
    let kind = delivery.events.front().copied().ok_or_else(corrupt)?;
    // 消息项先构造"不晚于其物理 index 的真实主消息前缀"闭包，与该组 prepared
    // producers 合并后按既有计量资格重新授权；状态项仍只授权本组材料。前缀
    // 只含更早物理项，不借后续通知或后面的新来源。
    let mut prefix = Vec::new();
    let material_bytes = match kind {
        InputEvent::Message(index) => {
            let context = delivery.prepared.messages.as_ref().ok_or_else(corrupt)?;
            let reader = MaterialRead::new(session, &delivery.owner, &delivery.physical);
            let messages = reader.messages(&context.view, &context.conversation)?;
            let end = messages
                .iter()
                .rposition(|message| message["index"].as_u64().is_some_and(|at| at <= index))
                .ok_or_else(corrupt)?;
            if messages[end]["index"].as_u64() != Some(index) {
                return Err(corrupt());
            }
            prefix = messages[..=end].to_vec();
            let items = reader.message_producers(&context.view, &prefix, &context.conversation)?;
            let mut closures: Vec<_> = delivery
                .prepared
                .producers
                .iter()
                .map(|group| (&group.view, &group.items[..]))
                .collect();
            closures.push((&context.view, &items[..]));
            super::inputs::qualify_material(
                session,
                &delivery.owner,
                &delivery.physical,
                &closures,
            )?
        }
        _ => super::inputs::qualify_delivery_metered(
            session,
            &delivery.owner,
            &delivery.physical,
            std::slice::from_ref(&delivery.prepared),
        )?,
    };
    observer.require_open()?;
    let input = delivery.prepared.value.as_ref().ok_or_else(corrupt)?;
    // Bounded like the Python/TypeScript readers: only the temporary body
    // copies this delivery materializes count — the InputView body clone and
    // the unique raw plus decoded artifact bytes the material reader retained
    // for its preparation. The published identity baseline is a comparison
    // value, not a retained body, so it is not charged here.
    let retained = delivery
        .body_bytes
        .checked_add(material_bytes)
        .ok_or_else(|| Error::new("slow-observer", 503))?;
    if retained > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    let kind = delivery.events.pop_front().ok_or_else(corrupt)?;
    let input = input.clone();
    let value = match kind {
        // message 事件沿公开历史投影携带该条消息（只取前缀的最后一项），本身
        // 不带 partial 字段；commitSeq 在 InputView 内与同组状态事件一致。
        InputEvent::Message(_) => {
            let target = prefix.last().ok_or_else(corrupt)?.clone();
            let message = message_page(std::slice::from_ref(&target), 0, 1)?["messages"][0].clone();
            json!({"type":"message","input":input,"message":message})
        }
        _ => {
            let name = match kind {
                InputEvent::Snapshot => "snapshot",
                InputEvent::Progress => "progress",
                InputEvent::Result => "result",
                InputEvent::Message(_) => unreachable!("handled above"),
            };
            let mut value = json!({"type":name,"input":input});
            // interactive 的状态事件显式携带 `partial`:无预览为 null;清除草稿
            // 读当前进程真实持有状态,不取登记时旧值。终态结果不带该字段。
            if observer.interactive && !matches!(kind, InputEvent::Result) {
                value["partial"] = turn_partial(session, observer, &input)?;
            }
            value
        }
    };
    let publish = delivery.publish.take();
    let terminal = delivery.terminal;
    let remainder = (!delivery.events.is_empty()).then_some(delivery);
    let terminal = remainder.is_none() && terminal;
    Ok(DeliveredInput {
        value,
        remainder,
        publish,
        terminal,
    })
}

fn complete_input(
    observer: &Observer,
    built: Result<Option<DeliveredInput>>,
) -> Option<Result<Value>> {
    let mut queue = observer.lock();
    if queue.ended {
        return queue.take_end();
    }
    match built {
        Ok(None) => {
            queue.release_inflight();
            None
        }
        Ok(Some(delivered)) => {
            if let Some(published) = delivered.publish {
                queue.input_published = Some(published);
            }
            if let Some(remainder) = delivered.remainder {
                queue.current = Some(remainder);
            } else {
                queue.release_inflight();
                if delivered.terminal {
                    queue.stop(None);
                }
            }
            queue.note_delivered(delivered_seq(&delivered.value));
            Some(Ok(delivered.value))
        }
        Err(error) => {
            let error = queue.bounded(error);
            queue.stop(None);
            Some(Err(error))
        }
    }
}

/// 一项事件自己的提交边界：活动、工具与 session delta 用顶层 `commitSeq`，
/// input 状态、消息与 input delta 用 InputView 的 `commitSeq`。
fn delivered_seq(value: &Value) -> u64 {
    value["commitSeq"]
        .as_u64()
        .or_else(|| value["input"]["commitSeq"].as_u64())
        .expect("a delivered watch event carries its commit boundary")
}

fn is_terminal_input(input: &Value) -> bool {
    matches!(
        input["status"].as_str(),
        Some("completed" | "failed" | "cancelled" | "discarded")
    )
}

/// InputView JSON identity: bool differs from number, and equal numeric values
/// compare equal across integer/float spellings such as `1` and `1.0`.
fn same_json(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(one), Value::Bool(two)) => one == two,
        (Value::Number(one), Value::Number(two)) => same_number(one, two),
        (Value::String(one), Value::String(two)) => one == two,
        (Value::Array(one), Value::Array(two)) => {
            one.len() == two.len() && one.iter().zip(two).all(|(a, b)| same_json(a, b))
        }
        (Value::Object(one), Value::Object(two)) => {
            one.len() == two.len()
                && one
                    .iter()
                    .all(|(key, value)| two.get(key).is_some_and(|other| same_json(value, other)))
        }
        _ => false,
    }
}

enum Integer {
    Signed(i64),
    Unsigned(u64),
}

fn integer(number: &serde_json::Number) -> Option<Integer> {
    number
        .as_i64()
        .map(Integer::Signed)
        .or_else(|| number.as_u64().map(Integer::Unsigned))
}

fn same_number(left: &serde_json::Number, right: &serde_json::Number) -> bool {
    match (integer(left), integer(right)) {
        (Some(Integer::Signed(one)), Some(Integer::Signed(two))) => one == two,
        (Some(Integer::Unsigned(one)), Some(Integer::Unsigned(two))) => one == two,
        (Some(Integer::Signed(one)), Some(Integer::Unsigned(two))) => one >= 0 && one as u64 == two,
        (Some(Integer::Unsigned(one)), Some(Integer::Signed(two))) => two >= 0 && one == two as u64,
        (Some(Integer::Signed(one)), None) => float_matches_signed(right.as_f64(), one),
        (Some(Integer::Unsigned(one)), None) => float_matches_unsigned(right.as_f64(), one),
        (None, Some(Integer::Signed(two))) => float_matches_signed(left.as_f64(), two),
        (None, Some(Integer::Unsigned(two))) => float_matches_unsigned(left.as_f64(), two),
        (None, None) => left.as_f64() == right.as_f64(),
    }
}

fn float_matches_signed(float: Option<f64>, integer: i64) -> bool {
    let Some(float) = float else { return false };
    if !float.is_finite()
        || float.fract() != 0.0
        || float < i64::MIN as f64
        || float >= 2_f64.powi(63)
    {
        return false;
    }
    let converted = float as i64;
    converted == integer && converted as f64 == float
}

fn float_matches_unsigned(float: Option<f64>, integer: u64) -> bool {
    let Some(float) = float else { return false };
    if !float.is_finite() || float.fract() != 0.0 || float < 0.0 || float >= 2_f64.powi(64) {
        return false;
    }
    let converted = float as u64;
    converted == integer && converted as f64 == float
}

/// 一项交付的收尾守卫：正常交付或拒绝后解除，unwind 时结束本条观察。
struct Delivering<'a> {
    observer: &'a Observer,
    settled: bool,
}

impl Drop for Delivering<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.observer
                .finish(Some(Error::new("observation-failed", 503)));
        }
    }
}

impl Drop for WatchStream {
    /// drop 只释放本条观察：标记结束、丢弃缓冲并唤醒原本未完成的 poll。
    ///
    /// 不调用业务 cancel/recover、不追加 Journal、不留计时器；注册表只持弱引用，
    /// 所以这里也不形成所有权环。
    fn drop(&mut self) {
        self.observer.finish(None);
        if let Some(session) = self.session.upgrade() {
            let registered = Arc::downgrade(&self.observer);
            // finish releases the observation lock before taking state, preserving
            // the state→observation order used by commit and close.
            session
                .lock()
                .observers
                .retain(|candidate| !Weak::ptr_eq(candidate, &registered));
        }
    }
}

impl Observer {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn registration(&self) -> Registration {
        self.lock()
            .registration
            .clone()
            .expect("registered observer has a fixed boundary")
    }

    /// 持有一条已提交通知；第 33 条或正文预算溢出丢弃全部未交付项并以
    /// `slow-observer` 结束。
    fn publish(&self, notice: Notice) {
        let body = notice.body;
        {
            let mut queue = self.lock();
            if queue.ended {
                return;
            }
            // 额度覆盖初始项、排队项和事件尚未交付完的当前项;正文预算计
            // 排队草稿(活动通知的 partials)与预览 chunk 文本。
            if queue.pending.len() + usize::from(queue.inflight) >= MAX_NOTICES
                || queue.draft_bytes.saturating_add(body) > MAX_BODY_BYTES
            {
                queue.stop(Some(Error::new("slow-observer", 503)));
            } else {
                queue.draft_bytes += body;
                queue.pending.push_back(QueueItem::Notice(notice));
            }
        }
        // 锁外唤醒：唤醒只调度消费者，提交栈里不运行它。
        self.waker.wake();
    }

    /// 持有一条本地预览唤醒;scope 决定已由调用方过滤,这里只负责同一套
    /// 额度与正文预算:入队失败即以 `slow-observer` 结束,不丢一部分 delta
    /// 后假装连续,也不阻塞模型流。
    fn publish_delta(&self, event: DeltaEvent) {
        let body = event.body_bytes();
        {
            let mut queue = self.lock();
            if queue.ended {
                return;
            }
            if queue.pending.len() + usize::from(queue.inflight) >= MAX_NOTICES
                || queue.draft_bytes.saturating_add(body) > MAX_BODY_BYTES
            {
                queue.stop(Some(Error::new("slow-observer", 503)));
            } else {
                queue.draft_bytes += body;
                queue.pending.push_back(QueueItem::Delta(event));
            }
        }
        self.waker.wake();
    }

    /// 结束本条观察一次：丢弃缓冲并唤醒尚未完成的 poll。
    fn finish(&self, error: Option<Error>) {
        {
            let mut queue = self.lock();
            if queue.ended && error.is_none() {
                return;
            }
            queue.stop(error);
        }
        self.waker.wake();
    }

    /// 回调返回后拒绝已失效的当前项。
    fn require_open(&self) -> Result<()> {
        let queue = self.lock();
        if !queue.ended {
            return Ok(());
        }
        Err(queue
            .ending
            .clone()
            .unwrap_or_else(|| Error::new("session-closed", 503)))
    }
}

/// 一次成功追加之后只入队内部通知，不调用消费者、授权或业务函数。
///
/// 运行摘要取自刚发布的 canonical records/order：只有仍是最高编号权威 `pending`
/// 的 attempt 才去读观测活性，所以已完成终态的批不会重复取得 writer 手里的那把
/// 锁。`held` 是原终态 writer 已持锁句柄在 settle 之后的普通预览副本,捕获时
/// 不得对这些句柄重复加锁(不可重入)。没有观察者时不捕获任何摘要；捕获失败
/// 只结束受影响观察，已成功 append 不因此返回失败。
pub(crate) fn publish(state: &mut SessionState, seq: u64, changes: &[Value], held: &[HeldPreview]) {
    state
        .observers
        .retain(|observer| observer.strong_count() > 0);
    let observers: Vec<_> = state.observers.iter().filter_map(Weak::upgrade).collect();
    if observers.is_empty() {
        return;
    }
    let has_activity = observers
        .iter()
        .any(|observer| observer.request_id.is_none());
    let has_input = observers
        .iter()
        .any(|observer| observer.request_id.is_some());
    let activity_runtime = has_activity.then(|| capture(state, held));
    let driving_inputs = has_input.then(|| super::inputs::driving_runtime(state).driving_inputs);
    let changed: Vec<String> = changes
        .iter()
        .map(|change| change["id"].as_str().unwrap_or_default().to_owned())
        .collect();
    for observer in observers {
        if observer.request_id.is_some() {
            let Some(driving_inputs) = &driving_inputs else {
                observer.finish(Some(Error::new("observation-failed", 503)));
                continue;
            };
            let runtime = NoticeRuntime::Input(crate::core::surface::InputRuntime {
                driving_inputs: driving_inputs.clone(),
            });
            observer.publish(Notice {
                seq,
                changed: changed.clone(),
                body: notice_body(&runtime),
                runtime,
                initial: false,
            });
        } else {
            match activity_runtime
                .as_ref()
                .expect("activity observers captured")
            {
                Ok(runtime) => {
                    let runtime = NoticeRuntime::Activity(runtime.clone());
                    observer.publish(Notice {
                        seq,
                        changed: changed.clone(),
                        body: notice_body(&runtime),
                        runtime,
                        initial: false,
                    })
                }
                Err(_) => observer.finish(Some(Error::new("observation-failed", 503))),
            }
        }
    }
}

/// 一条通知入队即计价的排队正文 UTF-8 字节:活动通知的 partials 草稿块;
/// input 状态通知不保留排队正文(Python/TypeScript 同口径)。
fn notice_body(runtime: &NoticeRuntime) -> usize {
    match runtime {
        NoticeRuntime::Activity(runtime) => runtime
            .partials
            .iter()
            .filter_map(|preview| preview["blocks"].as_array())
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .fold(0usize, |total, text| total.saturating_add(text.len())),
        NoticeRuntime::Input(_) => 0,
    }
}

/// 一次预览更新唤醒本 session 的观察所有者。
///
/// 由 attempt 句柄在**释放 observation 锁之后**调用,持有的是非阻塞 try-lock:
/// 入队绝不调用用户,任何失败都被静默丢弃,模型流永不阻塞——下一 chunk 的
/// 唤醒或已提交 partials 仍携带内容,序列号暴露丢失的 chunk。身份在入队时
/// 从已提交记录捕获一次,同一次折叠的每次交付携同一块身份。
pub(crate) fn notify_preview(state: &mut SessionState, reference: &str, number: u64) {
    state
        .observers
        .retain(|observer| observer.strong_count() > 0);
    if state
        .observers
        .iter()
        .all(|observer| observer.strong_count() == 0)
    {
        return;
    }
    let Some(event) = capture_delta(state, reference, number) else {
        return;
    };
    for observer in state.observers.iter().filter_map(Weak::upgrade) {
        // scope 决定是每个观察自己的:conversation 过滤,或 interactive 输入
        // 只收实际纳入该主 turn 的主回答 chunk。
        let accepts = if observer.request_id.is_some() {
            observer.interactive
                && event.main_answer
                && state
                    .journal
                    .records()
                    .get(&format!(
                        "input:{}",
                        observer.request_id.as_deref().unwrap_or_default()
                    ))
                    .is_some_and(|record| {
                        included_delivery(record)
                            && record["turnId"].as_str() == event.turn_id.as_deref()
                            && !sample_invalidated(state.journal.records(), &event.delta)
                    })
        } else {
            observer
                .conversation
                .as_deref()
                .is_none_or(|scope| Some(scope) == event.conversation_id.as_deref())
        };
        if accepts {
            observer.publish_delta(event.clone());
        }
    }
}

/// 从已提交记录捕获一条预览唤醒的身份与载荷;任何损坏只丢弃这次唤醒。
fn capture_delta(state: &SessionState, reference: &str, number: u64) -> Option<DeltaEvent> {
    let handle = state
        .attempt_observations
        .get(&(reference.to_owned(), number))?;
    let delta = {
        let observation = crate::core::model::observation::lock(handle);
        if observation.discarded {
            return None;
        }
        observation.last_delta()?
    };
    let records = state.journal.records();
    let request = records.get(&format!("request:{reference}"))?;
    let owner = preview_owner(records, request)?;
    let conversation_id = owner.conversation.and_then(|key| {
        records
            .get(key)
            .and_then(|record| record["conversationId"].as_str())
            .map(str::to_owned)
    });
    Some(DeltaEvent {
        commit_seq: state.journal.seq(),
        session_id: records
            .get("session")
            .and_then(|session| session["sessionId"].as_str())
            .unwrap_or_default()
            .to_owned(),
        conversation_id,
        turn_id: owner.turn.map(str::to_owned),
        main_answer: request["purpose"] == "answer"
            && owner.conversation == Some(crate::core::conversation::RECORD_KEY),
        delta,
    })
}

/// 一条冻结 request 的 owner 身份,沿 summary 链回溯;断链返回 None。
struct PreviewOwner<'a> {
    turn: Option<&'a str>,
    conversation: Option<&'a str>,
}

fn preview_owner<'a>(
    records: &'a BTreeMap<String, Value>,
    mut request: &'a Value,
) -> Option<PreviewOwner<'a>> {
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let owner = request.get("owner")?;
        let turn = match owner.get("turnId") {
            None | Some(Value::Null) => None,
            Some(Value::String(turn)) if !turn.is_empty() => Some(turn.as_str()),
            _ => return None,
        };
        let conversation = match owner.get("conversationKey") {
            None | Some(Value::Null) => None,
            Some(Value::String(key)) if !key.is_empty() => Some(key.as_str()),
            _ => return None,
        };
        if request["origin"] == "manual-compaction" {
            return Some(PreviewOwner { turn, conversation });
        }
        match request.get("summaryFor") {
            None | Some(Value::Null) => return Some(PreviewOwner { turn, conversation }),
            Some(Value::String(source)) => {
                if !seen.insert(source.as_str()) {
                    return None;
                }
                request = records.get(&format!("request:{source}"))?;
            }
            _ => return None,
        }
    }
}

/// 关闭一开始就让已有观察失效并唤醒等待方，不等业务收尾。
pub(crate) fn close(state: &mut SessionState) {
    state
        .observers
        .retain(|observer| observer.strong_count() > 0);
    for observer in state.observers.iter().filter_map(Weak::upgrade) {
        observer.finish(Some(Error::new("session-closed", 503)));
    }
    state.observers.clear();
}

/// 恢复这一条通知的完整物理 owner 与固定路径的已提交版本，锁外逐项授权。
fn deliver(
    session: &Arc<Session>,
    observer: &Observer,
    notice: &Notice,
) -> Result<(Value, Option<ToolGroup>)> {
    let registration = observer.registration();
    let (owner, physical, order, snapshot) = {
        let state = session.lock();
        if session.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let order = state.journal.order().to_vec();
        // 完整物理快照与 owner：只按这一版自己的已提交记录取值，不取固定路径
        // 的筛选结果，也不取最新镜像；partials 的逐项授权沿这份副本进行。
        let physical = state.journal.snapshot(None, Some(notice.seq));
        let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
        // 原路径 + 通知自己的 seq：A 的 head 可以不动，B 的提交也不过滤掉。
        let snapshot = HistorySnapshot::capture(
            &state,
            &MessageQuery {
                branch_id: registration.branch.clone(),
                until_commit: Some(notice.seq),
                ..Default::default()
            },
        )?;
        (owner, physical, order, snapshot)
    };
    let runtime = match &notice.runtime {
        NoticeRuntime::Activity(runtime) => runtime,
        NoticeRuntime::Input(_) => return Err(corrupt()),
    };
    qualify(session, observer, &owner)?;
    let view = activity_view(
        &snapshot.records,
        &snapshot.order,
        snapshot.until_commit,
        runtime,
        observer.conversation.as_deref(),
    )?;
    qualify(session, observer, &owner)?;
    // 预览接通后显式携 partials(空数组清除旧值);真实草稿按本通知自己的
    // 提交边界逐项授权:先基础 read,再原 model 与原 producers,再全部复核。
    authorize_notice_partials(
        session, observer, &view, notice.seq, &physical, &order, &owner,
    )?;
    // 初始项按原 call 首插顺序遍历当时可见的全部工具；后续通知用本批原序
    // changed ids 选择 call（首次去重、未知忽略）。整组共用同一 commitSeq。
    let call_refs = (!notice.initial).then(|| {
        notice
            .changed
            .iter()
            .filter_map(|id| id.strip_prefix("call:").map(str::to_owned))
            .collect::<Vec<_>>()
    });
    let cursor = ToolEventCursor::prepare(
        &snapshot.records,
        &snapshot.order,
        notice.seq,
        &runtime.active_tool_calls,
        observer.conversation.as_deref(),
        call_refs,
    )?;
    let group = (cursor.remaining() > 0).then(|| ToolGroup {
        owner: owner.clone(),
        cursor,
    });
    Ok((event(view, notice.initial), group))
}

/// 组内一个工具项：交付前后各一次基础 read；失败只结束本条观察一次。
fn deliver_tool(
    session: &Arc<Session>,
    observer: &Observer,
    mut group: ToolGroup,
) -> Result<(Value, Option<ToolGroup>)> {
    let owner = group.owner.clone();
    qualify(session, observer, &owner)?;
    let value = group.cursor.next_event()?;
    qualify(session, observer, &owner)?;
    let group = (group.cursor.remaining() > 0).then_some(group);
    Ok((value, group))
}

/// 本通知 partials 的逐项授权:先核排队草稿预算,再对每个 requestRef 复用
/// response 的原 model read 与原 producers(MaterialRead 整组共享,同一 artifact
/// 只保留一份),最后在本通知自己的提交边界复核。空数组清除旧值,无需授权。
fn authorize_notice_partials(
    session: &Arc<Session>,
    observer: &Observer,
    view: &Value,
    seq: u64,
    physical: &BTreeMap<String, Value>,
    order: &[String],
    owner: &Value,
) -> Result<()> {
    let Some(partials) = view["partials"]
        .as_array()
        .filter(|partials| !partials.is_empty())
    else {
        return Ok(());
    };
    let draft = observer.lock().draft_bytes;
    let preview_bytes = partials
        .iter()
        .filter_map(|preview| preview["blocks"].as_array())
        .flatten()
        .filter_map(|block| block["text"].as_str())
        .fold(0usize, |total, text| total.saturating_add(text.len()));
    if draft.saturating_add(preview_bytes) > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    let mut material = MaterialRead::new(session, owner, physical);
    for preview in partials {
        let reference = preview["requestRef"].as_str().ok_or_else(corrupt)?;
        super::request_material::authorize_preview(
            session,
            reference,
            seq,
            physical,
            order,
            owner,
            &mut material,
        )?;
        let draft = observer.lock().draft_bytes;
        if draft.saturating_add(material.retained_bytes()) > MAX_BODY_BYTES {
            return Err(Error::new("slow-observer", 503));
        }
    }
    Ok(())
}

/// 一条预览 chunk 的交付:按它自己的固定快照逐项授权——先基础 read,再原
/// model 与原 producers,再全部复核,最后 owner 与生命周期;不扫描最新消息,
/// 不缓存授权结论。commitSeq 取捕获时 journal head,身份在入队时已固定。
fn deliver_delta(session: &Arc<Session>, observer: &Observer, event: DeltaEvent) -> Result<Value> {
    let (owner, physical, order) = {
        let state = session.lock();
        if session.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let order = state.journal.order().to_vec();
        let physical = state.journal.snapshot(None, Some(event.commit_seq));
        let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
        (owner, physical, order)
    };
    qualify(session, observer, &owner)?;
    let reference = event.delta["requestRef"]
        .as_str()
        .ok_or_else(corrupt)?
        .to_owned();
    let mut material = MaterialRead::new(session, &owner, &physical);
    super::request_material::authorize_preview(
        session,
        &reference,
        event.commit_seq,
        &physical,
        &order,
        &owner,
        &mut material,
    )?;
    let draft = observer.lock().draft_bytes;
    if draft.saturating_add(material.retained_bytes()) > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    Ok(json!({
        "type": "delta",
        "sessionId": event.session_id,
        "commitSeq": event.commit_seq,
        "conversationId": event.conversation_id,
        "turnId": event.turn_id,
        "delta": event.delta,
    }))
}

/// 一条实际纳入该主 turn 的 interactive 输入的主回答 chunk:在 delta 自己的
/// 提交边界重做原输入准备,基础 read、交付资格与 preview 授权全部通过后才
/// 交付。child、summary 与 ask 永远不进输入流(scope 决定已在入队时做过)。
fn deliver_input_delta(
    session: &Arc<Session>,
    observer: &Observer,
    event: DeltaEvent,
) -> Result<Option<Value>> {
    let request_id = observer
        .request_id
        .as_deref()
        .expect("input observer has a fixed requestId");
    let registration = observer.registration();
    let (owner, physical, order, prepared) = {
        let state = session.lock();
        if session.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let order = state.journal.order().to_vec();
        let physical = state.journal.snapshot(None, Some(event.commit_seq));
        let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
        let runtime = super::inputs::driving_runtime(&state);
        let prepared = fixed_birth_branch(
            &state,
            event.commit_seq,
            request_id,
            registration.input_birth_branch.as_ref(),
        )
        .and_then(|()| {
            super::inputs::prepare(
                session,
                &state,
                &physical,
                event.commit_seq,
                request_id,
                &runtime,
                &owner,
            )
        });
        (owner, physical, order, prepared)
    };
    qualify_input_read(session, observer, &owner)?;
    let prepared = prepared?;
    let view = prepared
        .value
        .as_ref()
        .ok_or_else(|| Error::new("input-not-found", 404))?;
    if view["delivery"] != "included" || sample_invalidated(&physical, &event.delta) {
        return Ok(None);
    }
    let material_bytes = super::inputs::qualify_delivery_metered(
        session,
        &owner,
        &physical,
        std::slice::from_ref(&prepared),
    )?;
    let draft = observer.lock().draft_bytes;
    if draft.saturating_add(material_bytes) > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    let reference = event.delta["requestRef"]
        .as_str()
        .ok_or_else(corrupt)?
        .to_owned();
    let mut material = MaterialRead::new(session, &owner, &physical);
    super::request_material::authorize_preview(
        session,
        &reference,
        event.commit_seq,
        &physical,
        &order,
        &owner,
        &mut material,
    )?;
    let draft = observer.lock().draft_bytes;
    if draft.saturating_add(material.retained_bytes()) > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    let invalidated = session
        .lock()
        .journal
        .records()
        .contains_key(&interrupt_key(&event.delta).unwrap_or_default());
    if invalidated {
        return Ok(None);
    }
    Ok(Some(
        json!({"type": "delta", "input": view.clone(), "delta": event.delta}),
    ))
}

/// 本输入的 turn 当前仍持有的主回答草稿,逐项现读当前进程状态。
///
/// 清除草稿读真实持有状态,不取登记时旧值;无草稿显式 null。持有资格由
/// 句柄自己决定(未丢弃且草稿非空,归属本 turn 的 answer 候选),绑定已提交
/// 身份后按当前日志边界逐项授权——活草稿是进程状态,材料闭包读当前边界,
/// 不取旧 head。
fn turn_partial(session: &Arc<Session>, observer: &Observer, view: &Value) -> Result<Value> {
    if view["delivery"] != "included" {
        return Ok(Value::Null);
    }
    let Some(turn) = view["turnId"].as_str() else {
        return Ok(Value::Null);
    };
    let found = {
        let state = session.lock();
        if session.closing() || state.journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let mut found = None;
        for (identity, handle) in &state.attempt_observations {
            let observation = crate::core::model::observation::lock(handle);
            let Some(blocks) = observation.preview() else {
                continue;
            };
            let request = match state
                .journal
                .records()
                .get(&format!("request:{}", identity.0))
            {
                Some(request) if request.is_object() => request,
                _ => continue,
            };
            let owner = &request["owner"];
            if owner.is_object()
                && owner["turnId"] == json!(turn)
                && request["purpose"] == "answer"
                && owner["conversationKey"] == json!(crate::core::conversation::RECORD_KEY)
            {
                found = Some((identity.clone(), blocks.to_vec()));
                break;
            }
        }
        found
    };
    let Some(((reference, attempt), blocks)) = found else {
        return Ok(Value::Null);
    };
    let (owner, physical, order, seq) = {
        let state = session.lock();
        let order = state.journal.order().to_vec();
        let physical = state.journal.snapshot(None, None);
        let seq = state.journal.seq();
        let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
        (owner, physical, order, seq)
    };
    qualify_input_read(session, observer, &owner)?;
    let preview_bytes = blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .fold(0usize, |total, text| total.saturating_add(text.len()));
    {
        let draft = observer.lock().draft_bytes;
        if draft.saturating_add(preview_bytes) > MAX_BODY_BYTES {
            return Err(Error::new("slow-observer", 503));
        }
    }
    let mut material = MaterialRead::new(session, &owner, &physical);
    super::request_material::authorize_preview(
        session,
        &reference,
        seq,
        &physical,
        &order,
        &owner,
        &mut material,
    )?;
    let draft = observer.lock().draft_bytes;
    if draft.saturating_add(material.retained_bytes()) > MAX_BODY_BYTES {
        return Err(Error::new("slow-observer", 503));
    }
    let key = format!("interrupt:{reference}:{attempt}");
    if session.lock().journal.records().contains_key(&key) {
        return Ok(Value::Null);
    }
    Ok(json!(blocks))
}

/// 已纳入主轮的输入才接收原轮模型增量。`included` 是投递状态;
/// 现行绑定输入在认领记录落地前仍以 `accepted` 加 turnId 表示同一投递。
fn included_delivery(record: &Value) -> bool {
    match record["status"].as_str() {
        Some("included") => true,
        Some("accepted") => record["turnId"]
            .as_str()
            .is_some_and(|turn_id| !turn_id.is_empty()),
        _ => false,
    }
}

fn sample_invalidated(records: &BTreeMap<String, Value>, delta: &Value) -> bool {
    interrupt_key(delta).is_some_and(|key| records.contains_key(&key))
}

fn interrupt_key(delta: &Value) -> Option<String> {
    let reference = delta["requestRef"]
        .as_str()
        .filter(|value| !value.is_empty())?;
    let attempt = delta["attempt"].as_u64()?;
    Some(format!("interrupt:{reference}:{attempt}"))
}

/// 主 turn 的公开消息。打断说明交给公开页校验固定形状;其它 system 仍不交付。
fn public_turn_message(message: &Value) -> bool {
    if message.get("kind").and_then(Value::as_str) == Some("interrupt") {
        return true;
    }
    matches!(
        message["role"].as_str(),
        Some("user" | "assistant" | "tool")
    )
}

/// 一项的当前授权：固定 owner、当前主体与生命周期在回调前后各核一次。
fn qualify(session: &Arc<Session>, observer: &Observer, owner: &Value) -> Result<()> {
    observer.require_open()?;
    // owner 在注册时固定：后来的物理 owner 不顶替本次观察。
    if observer.registration().owner != *owner {
        return Err(Error::new("forbidden", 403));
    }
    let decision = session.authorize_metadata_read(owner);
    // 回调期间 return/close/溢出优先于它的三态裁决。
    observer.require_open()?;
    decision
}

/// 交付或拒绝当前项：组内还有工具项时额度由该组保持，回调期间的结束优先。
fn complete(
    observer: &Observer,
    built: Result<(Value, Option<ToolGroup>)>,
) -> Option<Result<Value>> {
    let mut queue = observer.lock();
    if queue.ended {
        queue.inflight = false;
        return queue.take_end();
    }
    match built {
        Ok((value, group)) => {
            if let Some(group) = group {
                // 本组还有未交付的工具项：通知额度到最后一项才释放。
                queue.tools = Some(group);
            } else {
                queue.release_inflight();
            }
            queue.note_delivered(delivered_seq(&value));
            Some(Ok(value))
        }
        Err(error) => {
            // 投影或宿主失败只结束本条观察，并在这一次交付后不再重复。
            let error = queue.bounded(error);
            queue.stop(None);
            Some(Err(error))
        }
    }
}

/// 一条观察事件：沿用原活动视图字段;partials 由真实投影给出,无预览时
/// 显式携空数组清除旧值。
fn event(view: Value, initial: bool) -> Value {
    let mut event = Map::new();
    if let Value::Object(fields) = view {
        event.extend(fields);
    }
    event.insert(
        "type".to_owned(),
        json!(if initial { "snapshot" } else { "activity" }),
    );
    event
        .entry("partials".to_owned())
        .or_insert_with(|| json!([]));
    Value::Object(event)
}

/// 注册时绑定所选 current 分支；generation/loop 不造分支。
fn bound_branch(state: &SessionState) -> Option<String> {
    match state.kind {
        SessionKind::Generation | SessionKind::Loop => None,
        SessionKind::Interactive | SessionKind::Workflow => state
            .journal
            .records()
            .get(crate::records::timeline::CURRENT_KEY)
            .and_then(|current| current["branchId"].as_str())
            .map(str::to_owned),
    }
}

/// 同一边界的普通运行摘要；观测活性只在 state→observation 次序下读取。
/// 原终态 writer 已持锁的句柄经 `held` 的普通副本读取,不重复加锁。
fn capture(state: &SessionState, held: &[HeldPreview]) -> Result<ActivityRuntime> {
    super::activity::capture_runtime(state, state.journal.records(), state.journal.order(), held)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::{MAX_NOTICES, Notice, NoticeRuntime, Observer, Queue, QueueItem};
    use crate::core::surface::ActivityRuntime;
    use crate::errors::Error;
    use serde_json::json;

    fn notice(seq: u64, initial: bool) -> Notice {
        Notice {
            seq,
            // 初始项是注册边界，不携任何批的 changed ids（与生产 publish 对齐）。
            changed: if initial {
                Vec::new()
            } else {
                vec![format!("input:{seq}")]
            },
            body: 0,
            runtime: NoticeRuntime::Activity(ActivityRuntime::default()),
            initial,
        }
    }

    fn observer() -> Observer {
        Observer {
            branch: None,
            conversation: None,
            request_id: None,
            interactive: false,
            owner: json!({"namespace": "test", "id": "alice"}),
            queue: std::sync::Mutex::new(Queue::default()),
            waker: futures_util::task::AtomicWaker::new(),
        }
    }

    #[test]
    fn the_budget_holds_the_initial_item_and_an_undelivered_current_one() {
        let observer = observer();
        // 初始项占一个额度；再来 31 条正好填满 32 条。
        observer.publish(notice(1, true));
        for seq in 2..=(MAX_NOTICES as u64) {
            observer.publish(notice(seq, false));
        }
        assert_eq!(observer.lock().pending.len(), MAX_NOTICES as usize);
        assert!(!observer.lock().ended);
        // 已出队但尚未交付完的当前项仍占额度：第 33 条丢弃全部未交付项。
        observer.lock().inflight = true;
        observer.publish(notice(MAX_NOTICES as u64 + 1, false));
        let queue = observer.lock();
        assert!(queue.ended);
        assert!(queue.pending.is_empty());
        assert_eq!(
            queue
                .ending
                .as_ref()
                .map(|error: &Error| error.code.clone()),
            Some("slow-observer".to_owned())
        );
    }

    #[test]
    fn notices_keep_their_original_seq_and_changed_ids_in_commit_order() {
        let observer = observer();
        observer.publish(notice(7, true));
        observer.publish(Notice {
            seq: 9,
            changed: vec!["input:a".to_owned(), "turn:t".to_owned()],
            body: 0,
            runtime: NoticeRuntime::Activity(ActivityRuntime::default()),
            initial: false,
        });
        let mut queue = observer.lock();
        let QueueItem::Notice(first) = queue.pending.pop_front().unwrap() else {
            panic!("expected notice");
        };
        let QueueItem::Notice(second) = queue.pending.pop_front().unwrap() else {
            panic!("expected notice");
        };
        assert_eq!((first.seq, first.initial), (7, true));
        assert!(first.changed.is_empty());
        assert_eq!(
            (second.seq, second.changed),
            (9, vec!["input:a".to_owned(), "turn:t".to_owned()])
        );
        assert!(!second.initial);
    }

    #[test]
    fn the_first_end_reason_is_delivered_once_and_then_done() {
        let mut queue = Queue::default();
        queue.pending.push_back(QueueItem::Notice(notice(1, true)));
        queue.stop(Some(Error::new("session-closed", 503)));
        assert_eq!(
            queue
                .take_end()
                .map(|item| item.map_err(|error| error.code)),
            Some(Err("session-closed".to_owned()))
        );
        assert!(queue.pending.is_empty());
        // 后续结束不抹掉已交付的原因，也不会重复保留它。
        queue.stop(Some(Error::new("slow-observer", 503)));
        assert!(queue.take_end().is_none());
    }

    fn message_prepared(
        records: std::collections::BTreeMap<String, serde_json::Value>,
        conversation: &str,
        turn_id: Option<&str>,
    ) -> crate::session::inputs::PreparedInput {
        let mut value = json!({
            "requestId": "r1", "status": "working",
            "progress": {"phase": "conversation"},
        });
        if let Some(turn) = turn_id {
            value["turnId"] = json!(turn);
        }
        crate::session::inputs::PreparedInput {
            value: Some(value),
            producers: Vec::new(),
            messages: Some(crate::session::inputs::InputMessages {
                view: crate::session::history::HistorySnapshot {
                    records,
                    order: Vec::new(),
                    branch_id: None,
                    head: None,
                    until_commit: 7,
                },
                conversation: conversation.to_owned(),
            }),
        }
    }

    #[test]
    fn select_messages_keeps_only_this_paths_committed_main_turn_messages() {
        let mut records = std::collections::BTreeMap::new();
        for (key, index, role, turn) in [
            ("message:main:1", 1, "user", "t1"),
            ("message:main:2", 2, "assistant", "t1"),
            ("message:main:5", 5, "system", "t1"),
            ("message:main:6", 6, "user", "t1"),
            ("message:main:7", 7, "tool", "t2"),
        ] {
            records.insert(
                key.to_owned(),
                json!({"index": index, "role": role, "turnId": turn}),
            );
        }
        let mut physical = std::collections::BTreeMap::new();
        for key in [
            "message:main:1",
            "message:main:2",
            "message:main:5",
            "message:main:7",
        ] {
            physical.insert(key.to_owned(), records[key].clone());
        }
        // 兄弟分支把同 id 提交成了另一个版本：捕获路径的版本才是本输入的消息。
        physical.insert(
            "message:main:6".to_owned(),
            json!({"index": 6, "role": "user", "turnId": "t1", "content": "sibling"}),
        );
        let prepared = message_prepared(records, "main", Some("t1"));
        let selected = super::select_messages(
            &[
                "message:child:9".to_owned(), // child/调查/委派会话：前缀不符
                "message:main:x".to_owned(),  // 非数字后缀
                "message:main:0".to_owned(),  // 0 号私有位置
                "message:main:1".to_owned(),
                "message:main:1".to_owned(), // 同批重复
                "message:main:4".to_owned(), // 不在捕获路径
                "message:main:5".to_owned(), // system 私有
                "message:main:6".to_owned(), // 兄弟分支版本
                "message:main:7".to_owned(), // 别的 turn
                "message:main:2".to_owned(),
            ],
            &physical,
            &prepared,
        );
        assert_eq!(selected, [1, 2]);
        // queued（未绑定 turn）输入与无消息上下文的 prepared 都不选消息。
        let queued = message_prepared(std::collections::BTreeMap::new(), "main", None);
        assert!(
            super::select_messages(&["message:main:1".to_owned()], &physical, &queued).is_empty()
        );
        let bare = crate::session::inputs::PreparedInput {
            value: Some(json!({"requestId": "r1", "status": "working"})),
            producers: Vec::new(),
            messages: None,
        };
        assert!(
            super::select_messages(&["message:main:1".to_owned()], &physical, &bare).is_empty()
        );
    }
}
