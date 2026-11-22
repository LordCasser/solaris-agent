//! 只读查询:在 `read` 授权范围内把已提交事实投影成视图,不写任何事实。
//!
//! safePoints 是查询层而不是命令层:它列的是**已持久提交**的 point 记录——安全点
//! 资格由产生它的那次提交固定,后来的运行忙态只让 rewind 拒绝,不抹去已提交的点。
//! 一次调用仍是一个固定快照:它复用 [history](history.rs) 的
//! [`HistorySnapshot::capture`] 解析分支/head/物理上界,并只从该快照的 records 里取
//! 祖先 seq 集合上的 point;续页用绑定同一 session/channel/读取种类/分支/head/上界
//! 的不透明游标,因此 current 之后怎么变都不影响原页。宿主回调(授权)一律在锁外
//! 发起;记录形状由 [records/timeline](../records/timeline/README.md) 提供,不读
//! session。
//!
//! [`open_work_of`] 是 rewind 命令(与 `when_idle`)的忙时判据:命令仍须按它拒绝
//! 在途工作下的分叉,但查询不再用它重算历史点的资格。

use serde_json::{Value, json};

use super::Session;
use super::history::{HistorySnapshot, MessageQuery, decode_cursor_value, encode_cursor_value};
use super::state::{
    CALL_PREFIX, CHILD_PREFIX, COMPACTION_OP_PREFIX, FINISHED, INBOX_PREFIX, INPUT_PREFIX,
    OPEN_TURNS, SessionState, TURN_PREFIX,
};
use crate::core::surface::DEFAULT_LIMIT;
use crate::definitions::Channel;
use crate::errors::{Error, Result};
use crate::records::r#loop as schedule;
use crate::records::timeline;

/// 模型 attempt 记录在日志里的变更 id 前缀(与 [session/stop](stop.rs) 的登记同形)。
const ATTEMPT_PREFIX: &str = "attempt:";
/// 游标里记录的读取种类:signature 不签名,但第二页只能回到同一个读取入口。
const CURSOR_KIND: &str = "safe-points";
/// 有界列表的页大小上限(根 timeline 合同的有界列表规则:默认 50,范围 1–200)。
const MAX_PAGE: u64 = 200;
/// 无 turn 输入仍可能拥有在途派发的状态:`blocked` 是可恢复检查点(宿主仍可
/// 显式取消它),已终结或丢弃的输入不算——那时 attempt 的终态早已先一步写下。
/// 绑定了 turn 的输入由那条 turn 自己说话,不进这个集合。
const LIVE_INPUTS: [&str; 3] = ["accepted", "queued", "blocked"];

impl Session {
    /// 列出已提交的安全点:给定分支(缺省原子捕获 current)路径上的全部持久 point。
    ///
    /// 一次调用是一个固定快照:分支与 head 解析、物理上界和 point 记录都取自同一次
    /// 锁内的 [`HistorySnapshot::capture`],分页按祖先 seq 的根在前顺序推进(同一 node
    /// 上的点按 pointId 有序)。点来自 records 里已持久化的 `point:` 记录,不按当前
    /// open work 重算资格:提交之后才出现的在途工作只让 rewind 拒绝,不隐藏已提交的
    /// 点,`blocked` 与关闭同样不抹去它们。公开项在原 `pointId`/`nodeId`/`kind` 上附
    /// 该快照里的 `commitSeq`(该 node 的 seq,不是页上界)与 `branchId`(创建该 node
    /// 的分支,不是查询分支);`requestId` 不派生,也不新增持久字段。
    ///
    /// `cursor` 是上一页返回的不透明字符串,绑定 session、channel、读取种类
    /// (`safe-points`)、分支、head、物理上界与下一页位置;带游标时不再跟随 current,
    /// 显式分支与绑定矛盾、跨 session/种类或格式损坏都是 `invalid-cursor` 400。
    ///
    /// 只读:不追加日志、不恢复、不取消、不切换分支;查询、重连或观察断开都不构成
    /// 收尾。时间线记录本身损坏按 `corrupt-session` 503 拒绝,不降级成空列表。
    /// generation 与 loop 没有分叉能力,按 channel kind 拒绝 `unsupported-capability`
    /// 400(不按"是否已有分支记录");未知的 branchId 是 `invalid-branch-id` 400。
    /// 没写过时间线记录的 session 早于分支:线性默认,没有任何点可列。
    pub fn safe_points(
        &self,
        branch: Option<&str>,
        cursor: Option<&str>,
        limit: Option<u64>,
    ) -> Result<Value> {
        if !supports_branching(self.channel()) {
            return Err(Error::new("unsupported-capability", 400));
        }
        self.check("read")?;
        // 分页形状与 `messages` 同一族规则:无效参数沿用 400,不新造错误码。
        let limit = limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::new("invalid-input", 400));
        }
        let cursor = cursor.map(|token| decode_cursor(self, token)).transpose()?;
        // 显式参数与已绑定的分支矛盾:先报冲突,不去用另一条分支解析。
        if let (Some(bound), Some(branch)) = (&cursor, branch) {
            if Some(branch) != bound.branch_id.as_deref() {
                return Err(invalid_cursor());
            }
        }
        let query = match &cursor {
            Some(bound) => MessageQuery {
                branch_id: bound.branch_id.clone(),
                head: bound.head.clone(),
                until_commit: Some(bound.until_commit),
                ..Default::default()
            },
            None => MessageQuery {
                branch_id: branch.map(str::to_owned),
                ..Default::default()
            },
        };

        let state = self.lock();
        let snapshot = HistorySnapshot::capture(&state, &query).map_err(|error| {
            match (&cursor, error.status) {
                // 绑定值来自游标:它们不成立就是游标坏了,不是调用方参数问题。
                (Some(_), 400) => invalid_cursor(),
                _ => error,
            }
        })?;
        let points = points_on_path(&snapshot)?;
        drop(state);

        let position = cursor.as_ref().map_or(0, |bound| bound.next_position);
        if let Some(bound) = &cursor {
            if bound.branch_id != snapshot.branch_id
                || bound.head != snapshot.head
                || bound.until_commit != snapshot.until_commit
            {
                return Err(invalid_cursor());
            }
        }
        let start = usize::try_from(position)
            .unwrap_or(points.len())
            .min(points.len());
        let items: Vec<Value> = points
            .iter()
            .skip(start)
            .take(limit as usize)
            .cloned()
            .collect();
        let read_so_far = position + items.len() as u64;
        let next_cursor = match read_so_far < points.len() as u64 {
            true => json!(encode_cursor(self, &snapshot, read_so_far)),
            false => Value::Null,
        };
        let branch_view = match (&snapshot.branch_id, &snapshot.head) {
            (Some(branch_id), Some(node_id)) => json!({"branchId": branch_id, "head": node_id}),
            _ => Value::Null,
        };
        Ok(
            json!({"items": items, "branch": branch_view, "untilCommit": snapshot.until_commit, "cursor": next_cursor}),
        )
    }
}

/// 快照里已持久的 point:按所属 node 的祖先 seq 排序,同一 node 上按 pointId 有序。
///
/// 快照 records 已按祖先 seq 集合与物理上界取到每个 id 的唯一版本,所以这里读到的
/// 就是"当时提交的决定"——不读 session 的最新日志、不重新判定忙闲。point 点名的
/// node 不在同一快照里意味着写入方违反了自己的合同,按损坏拒绝而不是静默丢点。
/// `branchId`/`commitSeq` 也只从这份快照的时间线派生,续页因此不会改口。
fn points_on_path(snapshot: &HistorySnapshot) -> Result<Vec<Value>> {
    let index = timeline::checked_timeline(&snapshot.records)?;
    let mut points = Vec::new();
    for point in index.points.values() {
        let node = index.nodes.get(&point.node_id).ok_or_else(corrupt)?;
        let item = point_item(point, &index, snapshot.branch_id.as_deref())?;
        points.push((node.seq, point.point_id.clone(), item));
    }
    points.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
    Ok(points.into_iter().map(|(_, _, item)| item).collect())
}

/// 一个公开项:已提交 point,加上该 node 在这份固定快照里的事实。
///
/// `commitSeq` 是该 node 的 seq,不是页的物理上界。`branchId` 是创建该 node
/// 时的当前分支,不是查询分支。`requestId` 仍不派生:它要的是与 node 同批的
/// 业务输入;这里不加字段,也不把这两个值写进持久记录。
fn point_item(
    point: &timeline::Point,
    index: &timeline::TimelineIndex,
    query_branch: Option<&str>,
) -> Result<Value> {
    let node = index.nodes.get(&point.node_id).ok_or_else(corrupt)?;
    let mut item = timeline::point_record(point);
    item["commitSeq"] = json!(node.seq);
    item["branchId"] = match creating_branch(index, node, query_branch)? {
        Some(branch_id) => json!(branch_id),
        None => Value::Null,
    };
    Ok(item)
}

/// 该 node 提交时的当前分支。
///
/// 候选是 chain 含该 node、且 `createdSeq` 不大于 node.seq 的分支,取
/// `createdSeq` 最大者。更晚的分叉共享祖先,但 node 写下时它还不存在。
/// 创建提交互不重复,所以 `createdSeq` 不会并列。已提交的点总有创建分支;
/// 没有候选时才回退查询分支,那是正常路径走不到的退路。
pub(crate) fn creating_branch(
    index: &timeline::TimelineIndex,
    node: &timeline::Node,
    query_branch: Option<&str>,
) -> Result<Option<String>> {
    let mut chosen: Option<&timeline::Branch> = None;
    for branch in index.branches.values() {
        if branch.created_seq > node.seq {
            continue;
        }
        if !timeline::chain(index, &branch.head)?
            .iter()
            .any(|node_id| node_id == &node.node_id)
        {
            continue;
        }
        if chosen.is_none_or(|current| branch.created_seq > current.created_seq) {
            chosen = Some(branch);
        }
    }
    Ok(chosen
        .map(|branch| branch.branch_id.clone())
        .or_else(|| query_branch.map(str::to_owned)))
}

/// 分页游标:上一页返回的不透明字符串里绑定的那组固定边界。
///
/// 不签名、不引依赖(与消息游标同一族的 hex JSON 编码),但每一项都在续页重新核对:
/// session/channel/读取种类决定它是否属于这次读取,分支/head/上界固定快照,位置是
/// 点列表的 ordinal。`branchId`/`head` 同时缺席就是写时间线之前的线性默认。
struct Cursor {
    branch_id: Option<String>,
    head: Option<String>,
    until_commit: u64,
    next_position: u64,
}

fn encode_cursor(session: &Session, snapshot: &HistorySnapshot, next_position: u64) -> String {
    let value = json!({
        "channel": session.channel().name(),
        "sessionId": session.session_id(),
        "kind": CURSOR_KIND,
        "branchId": snapshot.branch_id,
        "head": snapshot.head,
        "untilCommit": snapshot.until_commit,
        "nextPosition": next_position,
    });
    encode_cursor_value(&value)
}

fn decode_cursor(session: &Session, token: &str) -> Result<Cursor> {
    let value = decode_cursor_value(token).ok_or_else(invalid_cursor)?;
    if value.as_object().is_none_or(|fields| fields.len() != 7)
        || value["channel"] != session.channel().name()
        || value["sessionId"] != session.session_id()
        || value["kind"] != CURSOR_KIND
    {
        return Err(invalid_cursor());
    }
    let optional = |key: &str| match &value[key] {
        Value::Null => Ok(None),
        Value::String(text) if !text.is_empty() => Ok(Some(text.clone())),
        _ => Err(invalid_cursor()),
    };
    let branch_id = optional("branchId")?;
    let head = optional("head")?;
    if branch_id.is_some() != head.is_some() {
        return Err(invalid_cursor());
    }
    Ok(Cursor {
        branch_id,
        head,
        until_commit: value["untilCommit"].as_u64().ok_or_else(invalid_cursor)?,
        next_position: value["nextPosition"].as_u64().ok_or_else(invalid_cursor)?,
    })
}

fn invalid_cursor() -> Error {
    Error::new("invalid-cursor", 400)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

/// 该 kind 是否有分叉能力:只有 interactive 与 workflow 声明了四类 point kind。
///
/// 判据是 kind 而不是"日志里是否已有分支记录":generation/loop 从未写过时间线记录时
/// 同样不支持。公开视图的 `capabilities.rewind` 用同一组 kind(design-f9 六节)。
fn supports_branching(channel: &Channel) -> bool {
    channel.is_interactive() || channel.is_workflow()
}

/// 一次固定快照上的运行态计数:rewind(与 `when_idle`)的忙时判据。
///
/// 逐项取自已提交记录的当前值(`turn:`/`input:`/`call:`/`attempt:`/
/// `conversation:child:`/`inbox:`/`loop`),因此冷重放与实时追加得到同一组数:
/// 日志 records 是全部提交事实的镜像,而状态投影只镜像其中一部分(inbox 与
/// attempt 不在状态里)。
///
/// 未终结的工作由它的所有者计一次:interactive 的开放 turn(running/blocked)
/// 计 `unsettled_inputs`,绑定了 turn 的输入本身不重复计;没有 turn 的输入
/// (generation/workflow/loop,以及排队投递)按自己的状态计。`blocked` 是
/// 可恢复检查点而不是业务收尾,所以它挡住分叉。`queued` 单列,因为它排除的
/// 是"排队输入"这一条。
/// child 未收尾同时表达"父级回调尚未采用其结果":父级仍在执行时它自己的
/// 输入尚未终结。
///
/// 在途模型调用是唯一不能单独成立的来源:一条 `pending` attempt 只由仍活着
/// 的工作(见 [`live_dispatch`])拥有,没有活工作的 `pending` 是孤儿事实——
/// 见该函数的说明。
pub(crate) fn open_work_of(state: &SessionState, closing: bool) -> timeline::OpenWork {
    let mut open = timeline::OpenWork {
        closing,
        ..Default::default()
    };
    let live = live_dispatch(state);
    for (id, record) in state.journal.records() {
        let status = record["status"].as_str().unwrap_or_default();
        if id.starts_with(TURN_PREFIX) {
            if OPEN_TURNS.contains(&status) {
                open.unsettled_inputs += 1;
            }
        } else if id.starts_with(INPUT_PREFIX) {
            if status == "queued" {
                open.queued_inputs += 1;
            } else if status == "pending" {
                // 同轮打断已钉住目标 turn,但仍是未结输入,不计入排队容量。
                open.unsettled_inputs += 1;
            } else if !FINISHED.contains(&status) && record["turnId"].is_null() {
                open.unsettled_inputs += 1;
            }
        } else if id.starts_with(CALL_PREFIX) && status == "running" {
            open.unpaired_calls += 1;
        } else if id.starts_with(ATTEMPT_PREFIX) && status == "pending" && live {
            open.unpaired_calls += 1;
        } else if id.starts_with(CHILD_PREFIX) && status == "working" {
            open.open_children += 1;
        } else if id.starts_with(COMPACTION_OP_PREFIX) && matches!(status, "pending" | "blocked") {
            open.pending_auxiliary += 1;
        } else if id.starts_with(INBOX_PREFIX) && record["delivery"] == "pending" {
            open.pending_auxiliary += 1;
        } else if id == schedule::LOOP_KEY && record["active"].is_string() {
            open.scheduled_rounds += 1;
        }
    }
    if state
        .manual_driver
        .as_ref()
        .is_some_and(|driver| driver.is_driving())
        && open.pending_auxiliary == 0
    {
        open.pending_auxiliary += 1;
    }
    open
}

/// 本快照里是否还有工作拥有一次"此刻可能正在跑"的派发。
///
/// 一条 `pending` attempt 只在仍有活工作时算在途:开放 turn(running/blocked),
/// 或一条没有 turn 的活输入(generation/workflow/loop 的处理记录)。每次
/// attempt 的终态都先于它的输入终态写下,所以在没有活工作的日志里留存的
/// `pending` 是孤儿事实——那是一次被停止或崩溃打断的派发,它的本地收尾已经
/// 保存(`cancelled`、`result-unknown`,或关闭保留的可恢复检查点)。把它计成
/// 在途会让被取消过的 session 永久不可分叉,而合同明令禁止:调用方先停止,
/// 之后仍可分叉。
///
/// 归属是全局判定而不是逐条按 `requestRef` 关联:活工作本身已是未终结输入
/// (它抬高 `unsettled_inputs`),因此"有活工作"与"某条 attempt 被它拥有"
/// 在这里是同一条件。
fn live_dispatch(state: &SessionState) -> bool {
    state.journal.records().iter().any(|(id, record)| {
        (id.starts_with(TURN_PREFIX)
            && OPEN_TURNS.contains(&record["status"].as_str().unwrap_or_default()))
            || (id.starts_with(INPUT_PREFIX)
                && LIVE_INPUTS.contains(&record["status"].as_str().unwrap_or_default())
                && record["turnId"].is_null())
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::open_work_of;
    use crate::records::timeline::OpenWork;
    use crate::session::{SessionKind, SessionState};

    /// 一个空日志上的状态投影;返回的 TempDir 由调用方持有到用例结束。
    fn state(kind: SessionKind) -> (SessionState, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let journal =
            crate::storage::Journal::open(directory.path().join("session.jsonl")).unwrap();
        (SessionState::new(journal, kind), directory)
    }

    /// 生产写入顺序:一批先落盘(镜像进日志 records 投影),再镜像进状态。
    fn commit(state: &mut SessionState, changes: &[Value]) {
        state.journal.append(changes).unwrap();
        state.apply(changes);
    }

    fn change(id: &str, value: Value) -> Value {
        json!({"id": id, "value": value})
    }

    /// 一条无 turn 的输入:generation/workflow/loop 的输入即处理记录,
    /// interactive 的排队投递同样没有 turn。
    fn input(request_id: &str, status: &str) -> Value {
        change(
            &format!("input:{request_id}"),
            json!({"requestId": request_id, "status": status, "content": "hi"}),
        )
    }

    /// 一条已纳入输入与它的 turn:未终结的工作由 turn 计数。
    fn included(request_id: &str, input_status: &str, turn_status: &str) -> Vec<Value> {
        vec![
            change(
                &format!("input:{request_id}"),
                json!({"requestId": request_id, "status": input_status, "content": "hi", "turnId": "t1"}),
            ),
            change(
                "turn:t1",
                json!({"turnId": "t1", "requestId": request_id, "status": turn_status}),
            ),
        ]
    }

    /// 七种来源各自单独成立:每个计数只由它那一类事实抬高。
    ///
    /// 在途模型调用是唯一例外:它必须由活工作拥有(见
    /// [`live_dispatch`]),因此那一行同时抬高 `unsettled_inputs`。
    /// interactive 的开放 turn 也计 `unsettled_inputs`——绑定了 turn 的输入
    /// 自己不再计。
    #[test]
    fn each_open_source_is_counted_on_its_own() {
        let cases: Vec<(&str, Vec<Value>, OpenWork)> = vec![
            (
                "unpaired tool call",
                vec![
                    input("r1", "completed"),
                    change(
                        "call:x1",
                        json!({"callRef": "x1", "status": "running", "turnId": "t1"}),
                    ),
                ],
                OpenWork {
                    unpaired_calls: 1,
                    ..Default::default()
                },
            ),
            // 在途模型调用是唯一不能单独成立的来源:拥有它的那条 turn 必须自己
            // 还开着,所以这一行同时抬高 `unsettled_inputs`(与 Python/TS 的
            // 同一行同形)。
            (
                "pending model attempt under an open turn",
                [
                    included("r1", "accepted", "running").as_slice(),
                    &[change(
                        "attempt:a1:1",
                        json!({"number": 1, "status": "pending"}),
                    )],
                ]
                .concat(),
                OpenWork {
                    unsettled_inputs: 1,
                    unpaired_calls: 1,
                    ..Default::default()
                },
            ),
            (
                "queued input",
                vec![input("r1", "completed"), input("r2", "queued")],
                OpenWork {
                    queued_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "unsettled input",
                vec![input("r1", "accepted")],
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "blocked input",
                vec![input("r1", "blocked")],
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            // 开放 turn 是未终结工作的所有者:blocked 检查点同样挡住分叉。
            (
                "open turn",
                included("r1", "accepted", "running"),
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "blocked turn",
                included("r1", "accepted", "blocked"),
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            // 绑定了 turn 的输入不重复计:等待它 turn 的结论。
            (
                "bound input waits on its turn",
                vec![change(
                    "input:r1",
                    json!({"requestId": "r1", "status": "accepted", "content": "hi", "turnId": "t1"}),
                )],
                OpenWork::default(),
            ),
            (
                "open child",
                vec![
                    input("r1", "completed"),
                    change("conversation:child:t1:k", json!({"status": "working"})),
                ],
                OpenWork {
                    open_children: 1,
                    ..Default::default()
                },
            ),
            (
                "pending auxiliary work",
                vec![
                    input("r1", "completed"),
                    change("inbox:c1", json!({"delivery": "pending"})),
                ],
                OpenWork {
                    pending_auxiliary: 1,
                    ..Default::default()
                },
            ),
            (
                "scheduled round",
                vec![
                    input("r1", "completed"),
                    change("loop", json!({"active": "r1"})),
                ],
                OpenWork {
                    scheduled_rounds: 1,
                    ..Default::default()
                },
            ),
            (
                "closing",
                vec![input("r1", "completed")],
                OpenWork {
                    closing: true,
                    ..Default::default()
                },
            ),
            (
                "pending interrupt bound to a finished turn",
                vec![
                    change(
                        "input:r2",
                        json!({"requestId": "r2", "status": "pending", "content": "hi", "turnId": "t1"}),
                    ),
                    change(
                        "turn:t1",
                        json!({"turnId": "t1", "requestId": "r1", "status": "completed"}),
                    ),
                ],
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
        ];
        for (name, changes, expected) in cases {
            let (mut state, _directory) = state(SessionKind::Interactive);
            commit(&mut state, &changes);
            assert_eq!(open_work_of(&state, expected.closing), expected, "{name}");
        }
    }

    /// 收尾事实与丢弃都不算工作;计数按记录当前值合并多次提交。
    #[test]
    fn closed_and_discarded_inputs_leave_the_timeline_open() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(&mut state, &[input("r1", "accepted")]);
        commit(
            &mut state,
            &[input("r1", "completed"), input("r2", "queued")],
        );
        commit(&mut state, &[input("r2", "discarded")]);
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// pending attempt 只在仍有活工作拥有它时算在途;孤儿事实不挡分叉。
    ///
    /// 每次 attempt 的终态都先于它的输入终态写下,所以在已终结输入下留存的
    /// `pending` 是一次本地收尾已保存的派发(被停止或崩溃打断)。计它会令被取消
    /// 过的 session 永久不可分叉。表驱动逐行固定无 turn 输入的活集合
    /// (`accepted`/`queued`/`blocked` 都算拥有)与两个反例
    /// (`completed`/`cancelled`);开放 turn 的拥有路径由上一条表驱动覆盖。
    #[test]
    fn a_pending_attempt_is_in_flight_only_while_a_live_input_owns_it() {
        // 拥有 pending 的活输入自己要么是未终结输入(accepted/blocked),要么在排队。
        let owning = |own| OpenWork {
            unpaired_calls: 1,
            ..own
        };
        let accepted = || {
            owning(OpenWork {
                unsettled_inputs: 1,
                ..Default::default()
            })
        };
        let queued = || {
            owning(OpenWork {
                queued_inputs: 1,
                ..Default::default()
            })
        };
        let cases: Vec<(&str, Vec<Value>, OpenWork)> = vec![
            (
                "orphan under a completed input",
                vec![
                    input("r1", "completed"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                OpenWork::default(),
            ),
            (
                "orphan under a cancelled input",
                vec![
                    input("r1", "cancelled"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                OpenWork::default(),
            ),
            (
                "owned by an accepted input",
                vec![
                    input("r1", "accepted"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                accepted(),
            ),
            (
                "owned by a queued input",
                vec![
                    input("r1", "queued"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                queued(),
            ),
            (
                "owned by a blocked input",
                vec![
                    input("r1", "blocked"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                accepted(),
            ),
        ];
        for (name, changes, expected) in cases {
            let (mut state, _directory) = state(SessionKind::Interactive);
            commit(&mut state, &changes);
            assert_eq!(open_work_of(&state, false), expected, "{name}");
        }
    }

    /// 计数跨多批累积,同一记录被后续批次替换后不再计入。
    #[test]
    fn counts_follow_the_latest_value_of_each_record() {
        let (mut state, _directory) = state(SessionKind::Workflow);
        commit(
            &mut state,
            &[
                input("r1", "accepted"),
                change(
                    "call:x1",
                    json!({"callRef": "x1", "status": "running", "turnId": "t1"}),
                ),
                change("conversation:child:t1:k", json!({"status": "working"})),
            ],
        );
        assert_eq!(
            open_work_of(&state, false),
            OpenWork {
                unsettled_inputs: 1,
                unpaired_calls: 1,
                open_children: 1,
                ..Default::default()
            }
        );
        commit(
            &mut state,
            &[
                change(
                    "call:x1",
                    json!({"callRef": "x1", "status": "succeeded", "turnId": "t1"}),
                ),
                change("conversation:child:t1:k", json!({"status": "completed"})),
                input("r1", "completed"),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// 不是这些 id 的记录不参与计数:时间线记录本身不是工作事实。
    #[test]
    fn timeline_records_are_not_work_facts() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(
            &mut state,
            &[
                change(
                    "node:n1",
                    json!({"nodeId": "n1", "parent": null, "seq": 1, "depth": 1}),
                ),
                change(
                    "branch:b1",
                    json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}),
                ),
                change(
                    "point:p1",
                    json!({"pointId": "p1", "nodeId": "n1", "kind": "interactive-start"}),
                ),
                change("current", json!({"branchId": "b1", "head": "n1"})),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// 收件箱只数未消费的:`consumed` 与 `discarded` 都是已完成的事实。
    #[test]
    fn consumed_or_discarded_messages_are_not_pending_work() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(
            &mut state,
            &[
                change("inbox:c1", json!({"delivery": "consumed"})),
                change("inbox:c2", json!({"delivery": "discarded"})),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
        commit(
            &mut state,
            &[change("inbox:c3", json!({"delivery": "pending"}))],
        );
        assert_eq!(
            open_work_of(&state, false),
            OpenWork {
                pending_auxiliary: 1,
                ..Default::default()
            }
        );
    }
}
