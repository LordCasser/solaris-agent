//! 装配校验与 `AgentServer`:跨 session 的进程内运行时。
//!
//! 装配即取得数据卷所有权;session 按 (channel, sessionId) 惰性冷加载(空日志
//! 新建,已有日志重放恢复并按持久归属核对),`open` 只打开已存在对象,`list`
//! 是授权的只读列举,`delete` 删除静止 session 并清除其持久文件,`recover`
//! 显式收尾中断输入,`close` 先结算全部在途执行再关闭全部 Journal 并释放卷
//! 所有权。并发许可未实现。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Value, json};

use super::options::ServerOptions;
use crate::core::conversation::init_changes;
use crate::core::tool::mcp::McpConnection;
use crate::core::tool::{
    Registry, artifacts_dir, build_registry, channel_tools, conversation_tools,
    refreshed_conversation_tools, resolved_tools,
};
use crate::definitions::provider::SAFE_INTEGER;
use crate::definitions::{
    Channel, McpToolSource, ToolDefinition, ToolFaces, WorkflowChannel, convert_face,
    define_channel, freeze_surface, split_model, validate_provider,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding as binding_records;
use crate::records::r#loop as loop_records;
use crate::session::{
    Authorize, Decision, DelegationBinding, ResolveCredential, ResolvedConfiguration, Session,
    SessionParts, SessionState, expected_head_of, open_work_of, require_authority,
};
use crate::storage::{Journal, VolumeLock};
use crate::util::{clone, is_uuid, now};

use super::implementation;

/// 已接受删除的 session 在日志里的墓碑记录键:先于文件清理提交,使清理中断
/// 的残件不再作为有效 session 被 list/open/create 呈现。
const DELETED_KEY: &str = "deleted";

/// 一个 channel 的目录绑定:冻结的声明、provider、所选模型条目与有效用户工具。
#[derive(Clone)]
pub(crate) struct Binding {
    /// 本 channel 部署面的实现标识(装配期按声明冻结面计算,见
    /// [implementation](implementation.rs));session 创建即绑定它,rebind
    /// 把漂移中的绑定更新到它。
    pub available_hash: String,
    pub channel: Channel,
    pub provider: Value,
    pub model_entry: Value,
    /// 当前已发布的 server 级工具注册表快照。
    pub registry: Arc<Registry>,
    pub tools: Vec<Arc<ToolDefinition>>,
    /// workflow 的命名配置绑定;其他 kind 为空。
    pub configurations: Vec<ResolvedConfiguration>,
    /// interactive/workflow/loop 的委派目标绑定;未声明为空。
    pub delegation: Option<DelegationBinding>,
}

/// registry 键:session 身份由 channel 与 sessionId 共同确定。
type SessionKey = (String, String);

/// 进程内服务:一个数据目录上的活跃 session 集合。
pub struct AgentServer {
    data_dir: PathBuf,
    bindings: Mutex<HashMap<String, Binding>>,
    /// 本地 `define_tool` 注册,刷新时保持不动。
    local_tools: Vec<ToolDefinition>,
    /// 已装配的 MCP 来源:来源身份 → (连接, 该来源的注册面)。
    mcp: Mutex<HashMap<usize, (Arc<McpConnection>, Vec<Arc<ToolDefinition>>)>>,
    authorize: Authorize,
    resolve_credential: ResolveCredential,
    /// 注入协议。`None` 表示派发走内置 Chat，并由 attempt 按所选目录项解码。
    protocol: Option<Arc<dyn Protocol>>,
    sessions: Mutex<HashMap<SessionKey, Arc<Session>>>,
    /// 数据卷所有权;显式关闭时最后释放,服务被 drop 时随文件描述一起释放。
    lock: VolumeLock,
}

impl AgentServer {
    /// 校验部署声明、取得数据卷所有权并装配一个进程内服务。
    ///
    /// 卷已被其他进程持有时以 `volume-already-open` 409 拒绝,且不读、
    /// 不写、不修复该卷的任何 Journal。
    pub fn create(options: ServerOptions) -> Result<Self> {
        let catalog = catalog(options.providers)?;
        let (registry, mcp) = mcp_registration(&options.registered_tools, &options.mcp_sources)?;
        let registry = Arc::new(registry);
        let bindings = bindings(&catalog, options.channels, &registry)?;
        std::fs::create_dir_all(&options.data_dir)?;
        let lock = VolumeLock::acquire(&options.data_dir)?;
        Ok(Self {
            data_dir: options.data_dir,
            bindings: Mutex::new(bindings),
            local_tools: options.registered_tools,
            mcp: Mutex::new(mcp),
            authorize: options.authorize,
            resolve_credential: options.resolve_credential,
            protocol: options.protocol,
            sessions: Mutex::new(HashMap::new()),
            lock,
        })
    }

    /// 创建 session,或按原 (channel, sessionId) 返回内存中已登记的原对象。
    ///
    /// `metadata` 是可选 JSON object,与 session 身份、归属在首个初始化批内
    /// 原子保存;显式非 object 在任何持久化之前以 `invalid-metadata` 400 拒绝
    /// (幂等重试同样先校验,零追加)。幂等重试返回首个保存的 metadata,重试
    /// 参数不覆盖它。落在已接受删除且清理被中断的残件上的重试,先补完清理,
    /// 再在同一 ID 上建立全新对象。日志非空时先核对持久化记录的 channel 与
    /// 归属,再冷重放恢复——已收尾 input 保留原结果,未收尾 input 等待
    /// `recover`。归属不符是 `forbidden` 403,不泄露该 session 是否存在;
    /// 记录里的 channel 与请求不符是 `corrupt-session`。
    pub async fn create_session(
        &self,
        channel: &str,
        session_id: &str,
        principal: Value,
        metadata: Option<Value>,
    ) -> Result<Arc<Session>> {
        let binding = self.binding(channel)?;
        if !is_uuid(session_id) {
            return Err(Error::new("invalid-session-id", 400));
        }
        let metadata = metadata_value(metadata)?;
        require_authority(
            &self.authorize,
            "create",
            channel,
            Some(session_id),
            &principal,
        )?;
        let key: SessionKey = (channel.to_owned(), session_id.to_owned());
        let mut sessions = self.registry();
        if let Some(existing) = sessions.get(&key) {
            verify_logged(existing.session_record().as_ref(), channel, &principal)?;
            return Ok(Arc::clone(existing));
        }
        let path = self.journal_path(channel, session_id);
        let mut journal = Journal::open(&path)?;
        let session = if removed(&journal) {
            // 墓碑残件:先补完被中断的清理,再在同一 ID 上初始化新对象。
            journal.close();
            clear_session_files(&path)?;
            journal = Journal::open(&path)?;
            if journal.seq() == 0 {
                Arc::new(self.initialize(&binding, session_id, &principal, journal, metadata)?)
            } else {
                Arc::new(self.restore_logged(&binding, channel, session_id, &principal, journal)?)
            }
        } else if journal.seq() == 0 {
            Arc::new(self.initialize(&binding, session_id, &principal, journal, metadata)?)
        } else {
            Arc::new(self.restore_logged(&binding, channel, session_id, &principal, journal)?)
        };
        // loop 的唤醒回调需要 session 自己的句柄;收养阶段不装定时器。
        Session::attach(&session);
        sessions.insert(key, Arc::clone(&session));
        Ok(session)
    }

    /// 只打开已存在的 session:不创建空对象,不调度或恢复任何工作。
    ///
    /// 当前 `read` 裁决先于存在性:拒绝或不明的已知 ID 与未知 ID 得到同一
    /// 拒绝。活句柄按持久记录核对归属后原样返回;冷 session 从重放的日志
    /// 加载并登记,但它留下的工作等宿主显式 `recover()` 才收尾或派发。
    /// 缺失、未初始化、撕裂或已被移除的日志以 `session-not-found` 404 拒绝:
    /// open 从不创建日志文件、空 session 或初始化记录。
    pub async fn open_session(
        &self,
        channel: &str,
        session_id: &str,
        principal: Value,
    ) -> Result<Arc<Session>> {
        let binding = self.binding(channel)?;
        if !is_uuid(session_id) {
            return Err(Error::new("invalid-session-id", 400));
        }
        require_authority(
            &self.authorize,
            "read",
            channel,
            Some(session_id),
            &principal,
        )?;
        let key: SessionKey = (channel.to_owned(), session_id.to_owned());
        let mut sessions = self.registry();
        if let Some(existing) = sessions.get(&key) {
            verify_logged(existing.session_record().as_ref(), channel, &principal)?;
            return Ok(Arc::clone(existing));
        }
        let path = self.journal_path(channel, session_id);
        if !path.exists() {
            return Err(session_not_found());
        }
        let journal = Journal::open(path)?;
        if removed(&journal) || !journal.contains_record("session") {
            return Err(session_not_found());
        }
        let session =
            Arc::new(self.restore_logged(&binding, channel, session_id, &principal, journal)?);
        Session::attach(&session);
        sessions.insert(key, Arc::clone(&session));
        Ok(session)
    }

    /// 列举 channel 上当前可读的 session 及其公开视图。
    ///
    /// 只读入口:channel 级 `read` 裁决把门,每个交付项再复核一次调用方的
    /// 当前 `read`。绑定其他主体的 session 不出现在列表里(且不发起回调)。
    /// 列举不恢复、不调度、不创建:冷 session 加载日志只投影视图,不进
    /// registry。结果是排序后的有界全集——合同没有为该入口声明分页。被
    /// 移除或未初始化的日志跳过;放错或损坏的日志如实报告而非静默隐藏。
    pub fn list_sessions(&self, channel: &str, principal: &Value) -> Result<Vec<Value>> {
        let binding = self.binding(channel)?;
        require_authority(&self.authorize, "read", channel, None, principal)?;
        let caller = principal_key(principal);
        let sessions = self.registry();
        let mut live: Vec<(String, Arc<Session>)> = sessions
            .iter()
            .filter(|((name, _), _)| name == channel)
            .map(|((_, session_id), session)| (session_id.clone(), Arc::clone(session)))
            .collect();
        drop(sessions);
        live.sort_by(|left, right| left.0.cmp(&right.0));
        let mut items = Vec::new();
        for (session_id, session) in &live {
            let record = session.session_record().unwrap_or_default();
            let owner = principal_key(&record["owner"]);
            if owner.is_some() && owner != caller {
                continue;
            }
            if self.allowed("read", channel, session_id, principal) {
                items.push(session.view_projection()?);
            }
        }
        let directory = self.data_dir.join(channel);
        let mut cold: Vec<PathBuf> = match std::fs::read_dir(&directory) {
            Ok(entries) => entries
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|path| {
                    path.extension()
                        .is_some_and(|extension| extension == "jsonl")
                })
                .collect(),
            Err(_) => Vec::new(),
        };
        cold.sort();
        for path in cold {
            let Some(file_name) = path.file_stem().and_then(|stem| stem.to_str()) else {
                continue;
            };
            if live.iter().any(|(session_id, _)| session_id == file_name) || !is_uuid(file_name) {
                continue;
            }
            if let Some(view) =
                self.cold_view(&binding, channel, file_name, &path, caller, principal)?
            {
                items.push(view);
            }
        }
        items.sort_by(|left, right| {
            left["sessionId"]
                .as_str()
                .unwrap_or_default()
                .cmp(right["sessionId"].as_str().unwrap_or_default())
        });
        Ok(items)
    }

    /// 投影一个冷 session 的列表视图,不把它登记进 registry。
    ///
    /// 被移除与未初始化的日志跳过;放错或损坏的日志按 `corrupt-session`
    /// 报告。加载的日志交给恢复出的临时 session,错误路径由 RAII 释放句柄。
    fn cold_view(
        &self,
        binding: &Binding,
        channel: &str,
        session_id: &str,
        path: &Path,
        caller: Option<(&str, &str)>,
        principal: &Value,
    ) -> Result<Option<Value>> {
        let mut journal = Journal::open(path)?;
        if removed(&journal) || !journal.contains_record("session") {
            return Ok(None);
        }
        let session_record = journal.materialize("session")?;
        let record = logged_record(session_record.as_ref(), channel)?;
        let owner = principal_key(&record["owner"]);
        if owner.is_some() && owner != caller {
            return Ok(None);
        }
        if !self.allowed("read", channel, session_id, principal) {
            return Ok(None);
        }
        let session = self.restore_logged(binding, channel, session_id, principal, journal)?;
        Ok(Some(session.view_projection()?))
    }

    /// 删除一个静止的 session,随后清除其持久文件。
    ///
    /// 当前 `delete` 裁决针对 session 自己绑定的主体检查,回调在任何锁外
    /// 发起。忙碌的 session——open-work 判据(含已开始的关闭),加仍持有
    /// 未来触发的 loop 调度——以 `session-busy` 409 明确拒绝,不被隐式取消、
    /// 停止或丢弃。busy 判据与墓碑提交共享 session 的串行提交锁,没有接纳、
    /// 停止或终态能插进来。墓碑先落盘,然后才移除 registry 项、清除日志文件
    /// 与 artifact 目录,因此被中断的清理无法让该 session 再次经 list、open、
    /// recover 或同 ID create 呈现。已移除残件上的重复 delete 补完清理后仍以
    /// `session-not-found` 报告。对象缺失以 `session-not-found` 拒绝,且不
    /// 发起 delete 授权回调(没有可查询的绑定主体)。
    pub fn delete_session(&self, channel: &str, session_id: &str) -> Result<()> {
        let binding = self.binding(channel)?;
        if !is_uuid(session_id) {
            return Err(Error::new("invalid-session-id", 400));
        }
        let key: SessionKey = (channel.to_owned(), session_id.to_owned());
        let path = self.journal_path(channel, session_id);
        // 先释放 registry 锁再进入删除路径:delete_live 在自己的同步边界内
        // 重新取锁,临时守卫不得跨过它。
        let live = self.registry().get(&key).map(Arc::clone);
        if let Some(session) = live {
            return self.delete_live(channel, session_id, &key, &path, session);
        }
        self.delete_cold(&binding, channel, session_id, &key, &path)
    }

    /// 删除一个 registry 内的活 session:授权后,在"registry 锁 + session
    /// 提交锁"的同一段同步边界内复核在场、判定忙碌并提交墓碑,随后移除
    /// registry 项再清理文件。并发 delete 已把它移出可见集合时改走冷路径。
    fn delete_live(
        &self,
        channel: &str,
        session_id: &str,
        key: &SessionKey,
        path: &Path,
        session: Arc<Session>,
    ) -> Result<()> {
        require_authority(
            &self.authorize,
            "delete",
            channel,
            Some(session_id),
            session.principal(),
        )?;
        let mut sessions = self.registry();
        if !sessions.contains_key(key) {
            drop(sessions);
            let binding = self.binding(channel)?;
            return self.delete_cold(&binding, channel, session_id, key, path);
        }
        {
            let mut state = session.lock();
            if delete_busy(&state, session.closing()) {
                return Err(session_busy());
            }
            state.journal.append(&[tombstone(session_id, channel)])?;
            state.end_observers();
            state.journal.close();
        }
        // 可见集合先移除,文件随后清理:两步之间没有 await,而墓碑已先落盘。
        sessions.remove(key);
        drop(sessions);
        clear_session_files(path)
    }

    /// 删除一个不在 registry 内的 session:从日志恢复后按同一判据提交。
    ///
    /// 残件(墓碑已落盘)先补完清理再以 `session-not-found` 报告;授权用
    /// 日志里绑定的主体,在 registry 锁外发起。锁内只做纯恢复、busy 复核与
    /// 墓碑提交,与并发 create 的收养在同一把 registry 锁下串行。
    fn delete_cold(
        &self,
        binding: &Binding,
        channel: &str,
        session_id: &str,
        key: &SessionKey,
        path: &Path,
    ) -> Result<()> {
        if !path.exists() {
            return Err(session_not_found());
        }
        let mut journal = Journal::open(path)?;
        if removed(&journal) {
            // 已接受删除的残件:补完清理;对象不再作为有效 session 出现。
            journal.close();
            clear_session_files(path)?;
            return Err(session_not_found());
        }
        let owner = {
            let session_record = journal.materialize("session")?;
            let record = logged_record(session_record.as_ref(), channel)?;
            record["owner"].clone()
        };
        require_authority(&self.authorize, "delete", channel, Some(session_id), &owner)?;
        let sessions = self.registry();
        if let Some(session) = sessions.get(key).map(Arc::clone) {
            drop(sessions);
            return self.delete_live(channel, session_id, key, path, session);
        }
        let restored = self.restore_logged(binding, channel, session_id, &owner, journal)?;
        {
            let mut state = restored.lock();
            if delete_busy(&state, false) {
                return Err(session_busy());
            }
            state.journal.append(&[tombstone(session_id, channel)])?;
            state.end_observers();
            state.journal.close();
        }
        drop(sessions);
        clear_session_files(path)
    }

    /// 把一个静止的 interactive session 显式重绑到当前部署实现,返回更新后视图。
    ///
    /// `configure` 裁决针对 session 自己绑定的主体,回调一律在任何锁外发起。
    /// session 解析与 delete 同形:活句柄按持久记录核对归属后原样使用;否则
    /// 日志冷加载(缺失或已移除的 `session-not-found` 404),不登记进 registry。
    /// 错误优先级固化为「kind→格式→授权→业务」:非 interactive 的 channel
    /// 直接 `unsupported-capability` 400,零 configure 回调,workflow checkpoint
    /// 不隐式迁移;`{branchId, head}` 形状或部署标识形状非法 400。之后在
    /// session 的串行提交锁内复核业务:调用方的整对确认与已提交 `current`
    /// 比较(`stale-branch` 409,不误接纳并发更新)、部署标识
    /// (`implementation-mismatch` 409)与静止判据(delete 读的同一份 open-work
    /// 源;忙碌 `session-busy` 409,不隐式取消、等待或迁移)。全部业务复核与
    /// 绑定追加共享同一次提交锁,没有接纳、停止或终态能插进来。成功追加新的
    /// 绑定快照——初始记录与更早的每一份经 Journal 版本历史保持可寻址——并
    /// 镜像新绑定哈希;已绑定当前部署的同参重复 rebind 幂等成功且零追加。
    /// rebind 不建 timeline 节点、不推进分支头、不改任何既有 input、历史消息、
    /// 冻结 request、结果或 workflow 检查点:只有其后新接纳的输入用新绑定。
    /// 冷 session 可以直接 rebind(不经 open,不进 registry),投影视图后关闭
    /// 句柄。
    pub fn rebind_session(
        &self,
        channel: &str,
        session_id: &str,
        expected_head: &Value,
        implementation_hash: &str,
    ) -> Result<Value> {
        let binding = self.binding(channel)?;
        if !is_uuid(session_id) {
            return Err(Error::new("invalid-session-id", 400));
        }
        // kind 门先于一切回调:首版 rebind 只开放 interactive 的初始或 turn
        // 已收尾边界,其他 kind 没有"当前部署"可接受。
        if !binding.channel.is_interactive() {
            return Err(Error::new("unsupported-capability", 400));
        }
        let (branch_id, head) = expected_head_of(expected_head)?;
        if implementation_hash.is_empty() {
            return Err(Error::new("invalid-input", 400));
        }
        let key: SessionKey = (channel.to_owned(), session_id.to_owned());
        let live = self.registry().get(&key).map(Arc::clone);
        if let Some(session) = live {
            session.rebind_qualified(&branch_id, &head, implementation_hash)?;
            return session.view_projection();
        }
        self.rebind_cold(
            &binding,
            channel,
            session_id,
            &key,
            &branch_id,
            &head,
            implementation_hash,
        )
    }

    /// 对一个不在 registry 内的 session 重绑:从日志恢复后按同一判据提交。
    ///
    /// `configure` 裁决用日志里绑定的主体,在 registry 锁外发起;锁内只做纯
    /// 恢复、业务复核与绑定追加,与并发 create 的收养在同一把 registry 锁下
    /// 串行——恢复期间同 ID 的 create 被阻塞,不会出现同一日志的第二个持有
    /// 者。并发 create 先一步收养时改走活句柄路径(它自己重新裁决 configure)。
    fn rebind_cold(
        &self,
        binding: &Binding,
        channel: &str,
        session_id: &str,
        key: &SessionKey,
        branch_id: &str,
        head: &str,
        implementation_hash: &str,
    ) -> Result<Value> {
        let path = self.journal_path(channel, session_id);
        if !path.exists() {
            return Err(session_not_found());
        }
        let mut journal = Journal::open(path)?;
        if removed(&journal) {
            // 已接受删除的残件:对象不再作为有效 session 出现。
            journal.close();
            return Err(session_not_found());
        }
        let session_record = journal.materialize("session")?;
        let owner = logged_record(session_record.as_ref(), channel)?["owner"].clone();
        let sessions = self.registry();
        if let Some(session) = sessions.get(key).map(Arc::clone) {
            drop(sessions);
            session.rebind_qualified(branch_id, head, implementation_hash)?;
            return session.view_projection();
        }
        require_authority(
            &self.authorize,
            "configure",
            channel,
            Some(session_id),
            &owner,
        )?;
        let restored = self.restore_logged(binding, channel, session_id, &owner, journal)?;
        restored.commit_rebind(branch_id, head, implementation_hash)?;
        let view = restored.view_projection()?;
        restored.lock().journal.close();
        Ok(view)
    }

    /// 显式恢复入口:收尾 registry 内各 session 未终态的输入。
    ///
    /// 只有宿主显式调用才继续既有恢复合同;重复调用幂等。单个 session 的
    /// 存储失败原样上抛,不静默当作已收尾。
    pub fn recover(&self) -> Result<()> {
        let sessions: Vec<Arc<Session>> = self.registry().values().cloned().collect();
        for session in sessions {
            session.recover()?;
        }
        Ok(())
    }

    /// 结算全部在途执行,关闭全部 session 的 Journal,再释放数据卷所有权。
    ///
    /// 每个 session 先取消并等待其驱动任务结算,再关闭它的 Journal;关闭不是
    /// 业务取消,不写停止裁决或终态记录,可恢复的检查点保持不变。之后另一
    /// 进程可取得该卷所有权并按其日志恢复。
    ///
    /// `close` 按值消费服务:关闭之后不存在再次 `create_session` 的入口,所以
    /// 不需要运行期 `closed` 标志。所有权由 `VolumeLock` 的生存期界定:先结算
    /// 并关闭全部 Journal,再显式 `lock.close()` 释放;结算途中 panic 时服务被
    /// drop,Journal 与锁句柄一起关闭,卷同样被释放。
    pub async fn close(mut self) {
        let sessions: Vec<Arc<Session>> = self.registry().values().cloned().collect();
        for session in &sessions {
            session.close().await;
        }
        self.registry().clear();
        let connections: Vec<Arc<McpConnection>> = self
            .mcp
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .map(|(connection, _)| Arc::clone(connection))
            .collect();
        for connection in connections {
            connection.close().await;
        }
        self.lock.close();
    }

    /// 重连一个已装配的 MCP 来源,并整体替换它的注册面。
    ///
    /// 重连、重新列出、重新转换之后,才重建全部 channel 绑定。候选注册与绑定
    /// 都成立才交换:失败关闭新连接,旧面与旧连接保持。已保存的连接只在交换
    /// 之后替换,上一连接也只在交换之后关闭。进行中的轮次持有轮首复制的面;
    /// 下一轮与此后新建的 session 使用新面。返回相对旧面的名字差,两侧排序。
    pub async fn refresh_mcp_tools(&self, source: &Arc<McpToolSource>) -> Result<Value> {
        let key = Arc::as_ptr(source) as usize;
        let (old_connection, old_face) = {
            let mcp = self
                .mcp
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some((connection, face)) = mcp.get(&key) else {
                return Err(Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": "unknown-mcp-source"})));
            };
            (Arc::clone(connection), face.clone())
        };
        let connection = Arc::new(mcp_connect(source).await?);
        let committed = match self.candidate(source, &connection) {
            Ok(candidate) => candidate,
            Err(error) => {
                connection.close().await;
                return Err(error);
            }
        };
        source.store(Arc::clone(&connection));
        {
            let mut mcp = self
                .mcp
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mcp.insert(key, (Arc::clone(&connection), committed.face.clone()));
            let mut bindings = self
                .bindings
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *bindings = committed.bindings;
            let sessions = self.registry();
            for session in sessions.values() {
                let Some(binding) = bindings.get(session.channel().name()) else {
                    continue;
                };
                session.adopt_registration(
                    Arc::clone(&binding.registry),
                    binding.tools.clone(),
                    binding.configurations.clone(),
                    binding.delegation.clone(),
                    binding.available_hash.clone(),
                );
            }
        }
        old_connection.close().await;
        let old_names: std::collections::BTreeSet<_> =
            old_face.iter().map(|tool| tool.name.clone()).collect();
        let new_names: std::collections::BTreeSet<_> = committed
            .face
            .iter()
            .map(|tool| tool.name.clone())
            .collect();
        Ok(json!({
            "added": new_names.difference(&old_names).cloned().collect::<Vec<_>>(),
            "removed": old_names.difference(&new_names).cloned().collect::<Vec<_>>(),
        }))
    }

    /// 复制一个 channel 的当前绑定。锁只覆盖这次复制。
    fn binding(&self, channel: &str) -> Result<Binding> {
        self.bindings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(channel)
            .cloned()
            .ok_or_else(|| Error::new("unknown-channel", 404))
    }

    /// 用一个来源的新连接构造候选注册与全部 channel 绑定,不发布。
    fn candidate(
        &self,
        source: &Arc<McpToolSource>,
        connection: &Arc<McpConnection>,
    ) -> Result<Refreshed> {
        let face = convert_face(connection, source)?
            .into_iter()
            .map(Arc::new)
            .collect::<Vec<_>>();
        let key = Arc::as_ptr(source) as usize;
        let mcp = self
            .mcp
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut registered = self.local_tools.clone();
        for (existing, (_connection, existing_face)) in mcp.iter() {
            let tools = if *existing == key {
                &face
            } else {
                existing_face
            };
            for tool in tools {
                registered.push((**tool).clone());
            }
        }
        drop(mcp);
        let registry = Arc::new(build_registry(registered)?);
        let current = self
            .bindings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut bindings = HashMap::new();
        for (name, binding) in current.iter() {
            let mut binding = refreshed_binding(binding, &registry);
            rebuild_surface(&mut binding)?;
            bindings.insert(name.clone(), binding);
        }
        Ok(Refreshed { face, bindings })
    }

    /// 新建:先持久化 session 初始化记录(含主体归属),再在其上建立活跃 session。
    ///
    /// interactive 的初始化批次同时写入主 conversation 记录与它的 0 号前缀
    /// 消息(围栏加声明指令),因此第一条输入被接纳时历史已经完整。可选的
    /// create metadata 属于同一批:session 身份、归属与 metadata 是一个原子
    /// 事实(存储中断时既不确认创建,也不暴露只有其一的半成品)。
    fn initialize(
        &self,
        binding: &Binding,
        session_id: &str,
        principal: &Value,
        mut journal: Journal,
        metadata: Option<Value>,
    ) -> Result<Session> {
        let created_at = now();
        let mut session_snapshot = json!({
            "sessionId": session_id,
            "channel": binding.channel.name(),
            "kind": binding.channel.kind(),
            "contentVersion": match &binding.channel {
                Channel::Generation(channel) => &channel.version,
                Channel::Interactive(channel) => &channel.version,
                Channel::Workflow(channel) => &channel.version,
                Channel::Loop(channel) => &channel.version,
            },
            "owner": principal,
            "createdAt": created_at,
            "toolSources": tool_sources_snapshot(binding),
        });
        if let Some(max_concurrent_tools) = binding.channel.max_concurrent_tools() {
            session_snapshot["limits"] = json!({"maxConcurrentTools": max_concurrent_tools});
        }
        if !matches!(binding.channel, Channel::Generation(_)) {
            session_snapshot["recall"] = json!({"synthesis": binding.channel.recall().synthesis});
        }
        if let Some(metadata) = metadata {
            session_snapshot["metadata"] = clone(&metadata);
        }
        // 声明投影与宿主默认值在创建时冻结。未声明则不写该字段,旧日志因此
        // 读成空配置面,而不回落到当前 channel。
        if let Some(surface) = binding.channel.configuration() {
            session_snapshot[crate::definitions::SNAPSHOT_FIELD] = clone(surface);
        }
        capture_skills(&binding.channel, &mut session_snapshot, journal.path())?;
        let mut changes = vec![json!({
            "id": "session",
            "value": session_snapshot,
        })];
        if binding.channel.is_interactive() {
            changes.extend(init_changes(binding.channel.instructions()));
        }
        // 创建即绑定:初始绑定快照与 session 身份同一批原子提交(排在业务事实
        // 之后、时间线记录之前),冷重放据此读到创建时的绑定。
        changes.push(json!({
            "id": binding_records::BINDING_KEY,
            "value": binding_records::record(&binding.available_hash, &created_at),
        }));
        let changes = crate::session::timeline_commit::decorate(
            crate::session::SessionKind::of(&binding.channel),
            journal.records(),
            journal.seq() + 1,
            &changes,
            None,
        )?;
        journal.append(&changes)?;
        Session::new(
            self.parts(binding, session_id, principal, journal),
            created_at,
        )
    }

    /// 一次装配的固定输入:channel 绑定、日志与宿主回调。
    fn parts(
        &self,
        binding: &Binding,
        session_id: &str,
        principal: &Value,
        journal: Journal,
    ) -> SessionParts {
        SessionParts {
            session_id: session_id.to_owned(),
            channel: binding.channel.clone(),
            provider: binding.provider.clone(),
            model_entry: binding.model_entry.clone(),
            available_hash: binding.available_hash.clone(),
            journal,
            protocol: self.protocol.clone(),
            authorize: Arc::clone(&self.authorize),
            resolve_credential: Arc::clone(&self.resolve_credential),
            principal: principal.clone(),
            registry: Arc::clone(&binding.registry),
            tools: binding.tools.clone(),
            configurations: binding.configurations.clone(),
            delegation: binding.delegation.clone(),
        }
    }

    /// registry 的串行边界:创建、恢复与关闭都在同一把锁下可见。
    fn registry(&self) -> MutexGuard<'_, HashMap<SessionKey, Arc<Session>>> {
        self.sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// 一个 session 在本卷上的日志文件路径。
    fn journal_path(&self, channel: &str, session_id: &str) -> PathBuf {
        self.data_dir
            .join(channel)
            .join(format!("{session_id}.jsonl"))
    }

    /// 从一份已有日志恢复 session:先核对持久化记录的 channel 与归属,再按
    /// 原快照恢复并发上限(不采用当前部署值),最后经 `Session::restore`
    /// 冷重放。open/list/delete 的冷路径与 create 的重开共用这一段。
    fn restore_logged(
        &self,
        binding: &Binding,
        channel: &str,
        session_id: &str,
        principal: &Value,
        mut journal: Journal,
    ) -> Result<Session> {
        // 按 id 取 session。records() 会把 hydrate 前缀整份解码,冷开就把
        // 已闭合历史正文读进来。
        let session_record = journal.materialize("session")?;
        verify_logged(session_record.as_ref(), channel, principal)?;
        let mut frozen_binding = binding.clone();
        frozen_binding.channel = channel_from_snapshot(
            &frozen_binding.channel,
            session_record.as_ref().ok_or_else(corrupt_session)?,
        )?;
        Session::restore(self.parts(&frozen_binding, session_id, principal, journal))
    }

    /// 一次逐项三态裁决:拒绝或当前不明的条目停止交付,列表保留其余条目。
    fn allowed(&self, action: &str, channel: &str, session_id: &str, principal: &Value) -> bool {
        let access = json!({
            "action": action,
            "channel": channel,
            "sessionId": session_id,
            "principal": principal,
        });
        (self.authorize)(&access) == Decision::Allow
    }
}

/// 原绑定中真正可派发的用户工具来源；全局 registry 已保证同名定义唯一。
fn tool_sources_snapshot(binding: &Binding) -> Value {
    let mut sources = serde_json::Map::new();
    for tool in binding
        .tools
        .iter()
        .chain(
            binding
                .configurations
                .iter()
                .flat_map(|config| &config.tools),
        )
        .chain(
            binding
                .delegation
                .iter()
                .flat_map(|delegation| &delegation.targets)
                .flat_map(|target| &target.tools),
        )
    {
        sources.insert(tool.name.clone(), json!(tool.sources.clone()));
    }
    for name in crate::definitions::RESERVED_TOOL_NAMES {
        sources.insert(name.to_owned(), json!([]));
    }
    Value::Object(sources)
}

/// 复用一份已存在的日志前的核对:持久化 channel 与请求一致,归属也一致。
///
/// 持久化记录的 channel 与请求不符说明日志放错了位置,按 `corrupt-session`
/// 拒绝。持久化的 owner 以 namespace 与 id 界定一个主体:不同主体是
/// `forbidden` 403,且不泄露该 session 是否存在。没有 owner 的记录不声明
/// 身份,仍可重开。
fn verify_logged(record: Option<&Value>, channel: &str, principal: &Value) -> Result<()> {
    let record = logged_record(record, channel)?;
    let owner = principal_key(&record["owner"]);
    if owner.is_some() && owner != principal_key(principal) {
        return Err(Error::new("forbidden", 403));
    }
    Ok(())
}

/// 一份日志里可解释的 session 初始化记录:必须是对象,且 channel 与请求一致。
fn logged_record<'a>(record: Option<&'a Value>, channel: &str) -> Result<&'a Value> {
    let record = record
        .filter(|record| record.is_object())
        .ok_or_else(corrupt_session)?;
    if record["channel"].as_str() != Some(channel) {
        return Err(corrupt_session());
    }
    Ok(record)
}

/// 校验可选的 create metadata:省略保持缺省,object 原样通过。
///
/// 显式非 object 是合同的 `invalid-metadata` 400 拒绝;校验在任何持久化
/// 之前完成,被拒的 create 不留文件、不留 session、不留初始化记录(幂等
/// 重试同样先过这一门,零追加)。JSON null 与省略同形。
fn metadata_value(metadata: Option<Value>) -> Result<Option<Value>> {
    match metadata {
        None | Some(Value::Null) => Ok(None),
        Some(value) if value.is_object() => Ok(Some(value)),
        Some(_) => Err(Error::new("invalid-metadata", 400)),
    }
}

/// 这份日志是否属于已被接受的删除:墓碑在,文件清理就可能曾被中断。
fn removed(journal: &Journal) -> bool {
    journal.contains_record(DELETED_KEY)
}

/// 已接受删除的墓碑记录:先于文件清理提交,清理中断的残件不再作为有效
/// session 被 list/open/create 呈现。
fn tombstone(session_id: &str, channel: &str) -> Value {
    json!({
        "id": DELETED_KEY,
        "value": {
            "sessionId": session_id,
            "channel": channel,
            "deletedAt": now(),
        },
    })
}

/// 一个 session 是否仍持有删除不得切断的工作。
///
/// open-work 七项计数是 `when_idle` 与 rewind 读的同一份已提交事实;仍持有
/// 未来触发的 loop 调度同样使 session 忙碌——删掉它会搁浅那些触发,而停止
/// 它们是 delete 不得隐含的显式取消决定。`closing` 单独传入:已开始的关闭
/// 是未收尾工作,Python 的计数同形。
fn delete_busy(state: &SessionState, closing: bool) -> bool {
    open_work_of(state, closing).has_open_work()
        || state
            .journal
            .records()
            .get(loop_records::LOOP_KEY)
            .is_some_and(|schedule| !loop_records::holds_no_wait(schedule))
}

/// 新 session 扫描一次声明的 skills 目录,正文与可发现元数据写到 journal 旁。
///
/// 省略 `knowledge.ids` 时用发现到的 id 替换本批公开目录;指定列表与可发现条目缺一不可,
/// 不扩入未声明文件。两者并集共用同一份正文。扫描失败发生在初始化批之前。
fn capture_skills(channel: &Channel, record: &mut Value, journal_path: &Path) -> Result<()> {
    let knowledge = channel.knowledge();
    let has_knowledge = knowledge
        .directory
        .as_deref()
        .is_some_and(|directory| !directory.is_empty());
    let entries = knowledge.discoverable_entries.as_deref();
    if !has_knowledge && entries.is_none() {
        return Ok(());
    }
    let directory = if has_knowledge {
        knowledge.directory.as_deref()
    } else {
        knowledge.discoverable_directory.as_deref()
    };
    let Some(directory) = directory.filter(|directory| !directory.is_empty()) else {
        return Err(Error::new("invalid-configuration", 400));
    };
    if !record
        .get(crate::definitions::SNAPSHOT_FIELD)
        .is_some_and(Value::is_object)
    {
        return Err(Error::new("invalid-configuration", 400));
    }
    let (catalog, scanned_bodies) = crate::session::skills::scan_skills(directory, None)?;
    let mut bodies = std::collections::BTreeMap::new();
    if has_knowledge {
        let ids: &[String] = match knowledge.ids.as_deref() {
            Some(ids) => ids,
            None => {
                let options = record
                    .get_mut(crate::definitions::SNAPSHOT_FIELD)
                    .and_then(Value::as_object_mut)
                    .and_then(|configuration| configuration.get_mut("options"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| Error::new("invalid-configuration", 400))?;
                options.insert("knowledge".to_owned(), json!(catalog));
                &catalog
            }
        };
        for id in ids {
            let Some(body) = scanned_bodies.get(id) else {
                return Err(Error::new("invalid-configuration", 400));
            };
            bodies.insert(id.clone(), body.clone());
        }
    }
    if let Some(entries) = entries {
        for entry in entries {
            let Some(body) = scanned_bodies.get(&entry.id) else {
                return Err(Error::new("invalid-configuration", 400));
            };
            bodies.insert(entry.id.clone(), body.clone());
        }
        if !entries.is_empty() {
            let budget = knowledge
                .catalog_budget_tokens
                .unwrap_or(crate::definitions::DEFAULT_CATALOG_BUDGET);
            return crate::session::skills::write_catalog_snapshot(
                journal_path,
                &bodies,
                entries,
                budget,
            );
        }
    }
    crate::session::skills::write_snapshot(journal_path, &bodies)
}

/// 清除一个已移除 session 的日志文件与 artifact 目录。
///
/// 只在墓碑提交之后调用:这里的失败留下的是一个已被移除、没有任何入口
/// 会再把它呈现为有效 session 的残件。日志句柄已由调用方先关闭(与 Python
/// 的 `journal.close()` 同序),删除文件失败按 `storage-failed` 503 报告;
/// artifact 目录缺失不算失败,其余失败同码。
fn clear_session_files(journal_path: &Path) -> Result<()> {
    let artifacts = artifacts_dir(journal_path);
    std::fs::remove_file(journal_path).map_err(|_| storage_failed())?;
    crate::storage::remove_index_directory(journal_path)?;
    crate::session::skills::remove_snapshot(journal_path)?;
    match std::fs::remove_dir_all(&artifacts) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(storage_failed()),
    }
}

fn session_not_found() -> Error {
    Error::new("session-not-found", 404)
}

fn session_busy() -> Error {
    Error::new("session-busy", 409)
}

fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

/// Restore the tool limit from the original session snapshot, not the current deployment.
/// Older session records had no limits object and therefore retain the serial default.
fn channel_from_snapshot(channel: &Channel, record: &Value) -> Result<Channel> {
    let mut channel = channel.clone();
    let saved = match record.get("limits") {
        Some(limits) => {
            let limits = limits.as_object().ok_or_else(corrupt_session)?;
            match limits.get("maxConcurrentTools") {
                Some(value) => Some(
                    value
                        .as_u64()
                        .filter(|value| (1..=SAFE_INTEGER).contains(value))
                        .ok_or_else(corrupt_session)?,
                ),
                None => None,
            }
        }
        None => None,
    };
    if let Some(value) = saved {
        if channel.max_concurrent_tools().is_none() {
            return Err(corrupt_session());
        }
        channel.set_max_concurrent_tools(value);
    } else if channel.max_concurrent_tools().is_some() {
        channel.set_max_concurrent_tools(1);
    }
    match record.get("recall") {
        Some(recall) => {
            if matches!(channel, Channel::Generation(_)) {
                return Err(corrupt_session());
            }
            let object = recall.as_object().ok_or_else(corrupt_session)?;
            if object.len() != 1 {
                return Err(corrupt_session());
            }
            let synthesis = object
                .get("synthesis")
                .and_then(Value::as_bool)
                .ok_or_else(corrupt_session)?;
            channel.set_recall(crate::definitions::RecallDeclaration { synthesis });
        }
        None => {
            channel.set_recall(crate::definitions::RecallDeclaration { synthesis: false });
        }
    }
    Ok(channel)
}

/// 主体身份:namespace 与 id;声明不全时没有可比对的归属。
fn principal_key(principal: &Value) -> Option<(&str, &str)> {
    Some((principal["namespace"].as_str()?, principal["id"].as_str()?))
}

/// 日志缺少可解释的初始化记录。
fn corrupt_session() -> Error {
    Error::new("corrupt-session", 503)
}

struct Refreshed {
    face: Vec<Arc<ToolDefinition>>,
    bindings: HashMap<String, Binding>,
}

/// 已连接来源的工具并入 server 级注册。未连接来源在任何 session 之前拒绝。
fn mcp_registration(
    local: &[ToolDefinition],
    sources: &[Arc<McpToolSource>],
) -> Result<(
    Registry,
    HashMap<usize, (Arc<McpConnection>, Vec<Arc<ToolDefinition>>)>,
)> {
    let mut registered = local.to_vec();
    let mut mcp = HashMap::new();
    for source in sources {
        let Some(connection) = source.connection() else {
            return Err(Error::new("invalid-channel", 400).with_details(json!({
                "toolSource": source.name_prefix(),
                "reason": "mcp-source-not-connected",
            })));
        };
        let face = convert_face(&connection, source)?;
        registered.extend(face.iter().cloned());
        mcp.insert(
            Arc::as_ptr(source) as usize,
            (connection, face.into_iter().map(Arc::new).collect()),
        );
    }
    Ok((build_registry(registered)?, mcp))
}

/// 重连走运行时而不是 `source.connect`:后者在已有连接时幂等返回旧会话。
async fn mcp_connect(source: &McpToolSource) -> Result<McpConnection> {
    crate::core::tool::mcp::connect(&source.declared()).await
}

/// 刷新后的绑定:只替换可调用面,声明字段保持原样。
///
/// interactive 的 `channel.tools`、各配置与委派目标的 `configuration.tools`
/// 是部署声明,这里不回写。省略的声明重新继承当前面(workflow/loop 是整个
/// 注册面;interactive 目标以重新解析的 channel 面为上限),显式名单与新注册
/// 求交。注册面不再列出的名字直接退出,不拒绝刷新。availableHash 只读声明,
/// 解析结果变了也不动。
fn refreshed_binding(binding: &Binding, registry: &Arc<Registry>) -> Binding {
    let tools = if binding.channel.is_interactive() {
        resolved_tools(binding.channel.tool_names(), registry)
    } else {
        Vec::new()
    };
    let ceiling = if binding.channel.is_interactive() {
        Some(tools.as_slice())
    } else {
        None
    };
    let configurations = binding
        .configurations
        .iter()
        .map(|resolved| ResolvedConfiguration {
            tools: refreshed_conversation_tools(
                resolved.configuration.tools.as_deref(),
                registry,
                None,
            ),
            ..resolved.clone()
        })
        .collect();
    let delegation = binding
        .delegation
        .as_ref()
        .map(|delegation| DelegationBinding {
            max_generation: delegation.max_generation,
            max_children: delegation.max_children,
            targets: delegation
                .targets
                .iter()
                .map(|target| ResolvedConfiguration {
                    tools: refreshed_conversation_tools(
                        target.configuration.tools.as_deref(),
                        registry,
                        ceiling,
                    ),
                    ..target.clone()
                })
                .collect(),
        });
    with_available_hash(Binding {
        available_hash: String::new(),
        channel: binding.channel.clone(),
        provider: binding.provider.clone(),
        model_entry: binding.model_entry.clone(),
        registry: Arc::clone(registry),
        tools,
        configurations,
        delegation,
    })
}

/// 校验 provider 声明并建立 id → 声明的目录。
fn catalog(providers: Vec<Value>) -> Result<HashMap<String, Value>> {
    let mut catalog = HashMap::new();
    for provider in providers {
        let checked = validate_provider(&provider)?;
        let id = checked["id"].as_str().unwrap_or_default().to_owned();
        if catalog.contains_key(&id) {
            return Err(Error::new("invalid-provider-id", 400));
        }
        catalog.insert(id, checked);
    }
    Ok(catalog)
}

/// 把每个 channel 的 `provider/model` 解析成部署绑定。
///
/// interactive channel 声明的工具名在这里与 server 级注册求交:声明的名字
/// 必须已注册,否则装配以 `invalid-channel` 拒绝。workflow 没有 channel 级
/// 模型:它的每个命名配置各自解析 provider、模型条目与用户工具声明。配置与
/// 委派目标的 `tools` 是三态:省略继承可继承面,`[]` 没有用户工具,显式名单
/// 与该面求交。
fn bindings(
    catalog: &HashMap<String, Value>,
    channels: Vec<Channel>,
    registry: &Arc<Registry>,
) -> Result<HashMap<String, Binding>> {
    let mut bindings: HashMap<String, Binding> = HashMap::new();
    for channel in channels {
        let defined = define_channel(channel)?;
        if bindings.contains_key(defined.name()) {
            return Err(Error::new("invalid-channel-id", 400));
        }
        let mut binding = bind(catalog, defined, registry)?;
        rebuild_surface(&mut binding)?;
        bindings.insert(binding.channel.name().to_owned(), binding);
    }
    Ok(bindings)
}

/// 一个已解析绑定里各配置选择器真正拥有的用户工具名。
///
/// `main` 是 interactive channel 已解析的工具,workflow/loop 的每个命名配置与
/// `delegate:<target>` 是各自绑定解析出的面;generation 不开放工具选择器。声明期
/// 只有各 conversation 自己的声明,继承面与注册面求交都发生在这之后。
fn effective_faces(binding: &Binding) -> ToolFaces {
    let mut faces = ToolFaces::new();
    if binding.channel.is_interactive() {
        faces.insert("main".to_owned(), tool_names(&binding.tools));
    }
    for configuration in &binding.configurations {
        faces.insert(
            configuration.configuration.name.clone(),
            tool_names(&configuration.tools),
        );
    }
    if let Some(delegation) = &binding.delegation {
        for target in &delegation.targets {
            faces.insert(
                format!("delegate:{}", target.configuration.name),
                tool_names(&target.tools),
            );
        }
    }
    faces
}

fn tool_names(tools: &[Arc<ToolDefinition>]) -> Vec<String> {
    tools.iter().map(|tool| tool.name.clone()).collect()
}

/// 按绑定解析出的有效面重建采纳 channel 副本的公开配置面。
///
/// 声明期快照只能按各 conversation 自己的声明投影,装配期的面才包含继承与
/// 求交的结果。只改采纳副本:`tools` 选项不超出该面、宿主默认就是该面,其余
/// 节与声明期一致。声明原文、声明期的 preview、以及只取声明名的 availableHash
/// 都不动;新建 session 才把重建后的面冻结进自己的初始化记录。
fn rebuild_surface(binding: &mut Binding) -> Result<()> {
    let Some(declaration) = binding.channel.declared_configuration().cloned() else {
        return Ok(());
    };
    let faces = effective_faces(binding);
    let surface = freeze_surface(&binding.channel, Some(declaration), Some(&faces))?;
    binding.channel.set_configuration(surface);
    Ok(())
}

/// 单个 channel 的目录绑定:provider 声明、所选模型条目与有效用户工具。
///
/// 检查点驱动的流程 kind(workflow 与 loop)没有 channel 级模型:它们的每个
/// 命名配置各自解析 provider、模型条目与用户工具,因此按 [`Channel::flow`]
/// 读到的那份声明绑定。
fn bind(
    catalog: &HashMap<String, Value>,
    channel: Channel,
    registry: &Arc<Registry>,
) -> Result<Binding> {
    let Some(flow) = channel.flow() else {
        let model = channel
            .model()
            .ok_or_else(|| Error::new("invalid-channel", 400))?;
        let (provider_id, model_id) = split_model(model)?;
        let provider = catalog
            .get(provider_id)
            .ok_or_else(|| Error::new("unknown-provider", 400))?;
        let entry = model_entry(provider, model_id)?;
        let tools = if channel.is_interactive() {
            let tools = channel_tools(channel.tool_names(), registry)?;
            require_deferred(channel.deferred_tools(), &tools, registry)?;
            tools
        } else {
            Vec::new()
        };
        // interactive 的已解析工具是它委派目标的继承面;generation 没有工具面,
        // 也没有委派声明。
        let ceiling = if channel.is_interactive() {
            Some(tools.as_slice())
        } else {
            None
        };
        let delegation = channel
            .delegation()
            .map(|declared| delegation_binding(catalog, declared, registry, ceiling))
            .transpose()?;
        let binding = Binding {
            available_hash: String::new(),
            channel,
            provider: provider.clone(),
            model_entry: entry,
            registry: Arc::clone(registry),
            tools,
            configurations: Vec::new(),
            delegation,
        };
        return Ok(with_available_hash(binding));
    };
    let configurations = configurations(catalog, &flow, registry)?;
    // 流程 kind 的委派绑定逐 target 走同一个 [`delegation_binding`]:调查因此与
    // 主 conversation 用同一套协调机制,而不是第二套。
    // workflow/loop 没有 channel 级工具:配置与委派目标都以整个注册面为
    // 可继承面,因此这里传 `None`。
    let delegation = channel
        .delegation()
        .map(|declared| delegation_binding(catalog, declared, registry, None))
        .transpose()?;
    Ok(with_available_hash(Binding {
        available_hash: String::new(),
        channel,
        provider: Value::Null,
        model_entry: Value::Null,
        registry: Arc::clone(registry),
        tools: Vec::new(),
        configurations,
        delegation,
    }))
}

/// 装配即计算该 channel 的部署实现标识:descriptor 只由其余绑定字段派生。
fn with_available_hash(mut binding: Binding) -> Binding {
    binding.available_hash = implementation::hash(&binding);
    binding
}

/// 拒绝重复、保留、未注册或超出该位置静态普通工具上限的延迟工具名。
fn require_deferred(
    names: Option<&[String]>,
    face: &[Arc<ToolDefinition>],
    registry: &Registry,
) -> Result<()> {
    let Some(names) = names else {
        return Ok(());
    };
    let allowed: HashSet<&str> = face.iter().map(|tool| tool.name.as_str()).collect();
    let mut seen = HashSet::with_capacity(names.len());
    for name in names {
        if !seen.insert(name.as_str())
            || crate::definitions::RESERVED_TOOL_NAMES.contains(&name.as_str())
            || !registry.contains_key(name)
            || !allowed.contains(name.as_str())
        {
            return Err(Error::new("invalid-channel", 400));
        }
    }
    Ok(())
}

/// interactive/workflow/loop 委派目标的绑定:每个目标解析自己的 provider、
/// 模型与用户工具。
///
/// `ceiling` 是该 channel 的可继承工具面:interactive 传它已解析的用户工具,
/// workflow/loop 传 `None`(整个注册面)。目标声明的三态按这份面解析。
fn delegation_binding(
    catalog: &HashMap<String, Value>,
    declared: &crate::definitions::Delegation,
    registry: &Registry,
    ceiling: Option<&[Arc<ToolDefinition>]>,
) -> Result<DelegationBinding> {
    let mut targets = Vec::new();
    for target in &declared.targets {
        let (provider_id, model_id) = split_model(&target.model)?;
        let provider = catalog
            .get(provider_id)
            .ok_or_else(|| Error::new("unknown-provider", 400))?;
        let tools = conversation_tools(target.tools.as_deref(), registry, ceiling)?;
        require_deferred(target.deferred_tools.as_deref(), &tools, registry)?;
        targets.push(ResolvedConfiguration {
            configuration: target.clone(),
            provider: provider.clone(),
            model_entry: model_entry(provider, model_id)?,
            tools,
        });
    }
    Ok(DelegationBinding {
        max_generation: declared.max_generation,
        max_children: declared.max_children,
        targets,
    })
}

/// workflow/loop 命名配置的绑定:每个配置解析自己的 provider、模型与用户工具。
///
/// 流程 kind 没有 channel 级工具,省略 `tools` 的配置继承整个注册面。
fn configurations(
    catalog: &HashMap<String, Value>,
    flow: &WorkflowChannel,
    registry: &Registry,
) -> Result<Vec<ResolvedConfiguration>> {
    let mut resolved = Vec::new();
    for configuration in &flow.configurations {
        let (provider_id, model_id) = split_model(&configuration.model)?;
        let provider = catalog
            .get(provider_id)
            .ok_or_else(|| Error::new("unknown-provider", 400))?;
        let tools = conversation_tools(configuration.tools.as_deref(), registry, None)?;
        require_deferred(configuration.deferred_tools.as_deref(), &tools, registry)?;
        resolved.push(ResolvedConfiguration {
            configuration: configuration.clone(),
            provider: provider.clone(),
            model_entry: model_entry(provider, model_id)?,
            tools,
        });
    }
    Ok(resolved)
}

/// provider 目录里的模型条目。
fn model_entry(provider: &Value, model_id: &str) -> Result<Value> {
    provider["models"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["id"] == model_id)
        .cloned()
        .ok_or_else(|| Error::new("invalid-model", 400))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures_util::future::BoxFuture;
    use serde_json::{Value, json};

    use super::{Binding, channel_from_snapshot, refreshed_binding, with_available_hash};
    use crate::core::tool::{Registry, build_registry};
    use crate::definitions::{
        Channel, Delegation, InteractiveChannel, Replay, ToolDefinition, WorkflowChannel,
        WorkflowConfiguration, define_delegation,
    };
    use crate::session::{DelegationBinding, ResolvedConfiguration};

    fn probe(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: "probe".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute: Arc::new(
                |_value: Value| -> BoxFuture<'static, crate::errors::Result<Value>> {
                    Box::pin(async { Ok(json!({})) })
                },
            ),
            to_model: None,
            sources: Vec::new(),
            replay: Replay::Unsafe,
        }
    }

    fn registry(names: &[&str]) -> Arc<Registry> {
        Arc::new(build_registry(names.iter().map(|name| probe(name)).collect()).unwrap())
    }

    fn names(tools: &[Arc<ToolDefinition>]) -> Vec<String> {
        tools.iter().map(|tool| tool.name.clone()).collect()
    }

    fn configuration(name: &str, tools: Option<Vec<String>>) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            tools,
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }
    }

    fn resolved(configuration: WorkflowConfiguration) -> ResolvedConfiguration {
        ResolvedConfiguration {
            configuration,
            provider: json!({"id": "prov"}),
            model_entry: json!({"id": "text"}),
            tools: Vec::new(),
        }
    }

    fn workflow(
        configuration: &WorkflowConfiguration,
        target: Option<&WorkflowConfiguration>,
    ) -> Binding {
        let delegation = target.map(|target| DelegationBinding {
            max_generation: 1,
            max_children: 2,
            targets: vec![resolved(target.clone())],
        });
        with_available_hash(Binding {
            available_hash: String::new(),
            channel: Channel::Workflow(WorkflowChannel {
                recall: None,
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                name: "flow".into(),
                version: "1".into(),
                configurations: vec![configuration.clone()],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial: Arc::new(|_content: &str| Ok(json!({}))),
                advance: Arc::new(
                    |_state: Value, _context: crate::core::execution::WorkflowContext| {
                        Box::pin(async { Ok(()) })
                    },
                ),
                read_output: None,
                delegation: None,
                timeout_ms: None,
            }),
            provider: json!({"id": "prov"}),
            model_entry: json!({"id": "text"}),
            registry: Arc::new(Registry::new()),
            tools: Vec::new(),
            configurations: vec![resolved(configuration.clone())],
            delegation,
        })
    }

    fn interactive(tools: Option<Vec<String>>, target: &WorkflowConfiguration) -> Binding {
        let delegation = Some(
            define_delegation(Delegation {
                max_generation: 1,
                max_children: 2,
                targets: vec![target.clone()],
            })
            .unwrap(),
        );
        with_available_hash(Binding {
            available_hash: String::new(),
            channel: Channel::Interactive(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                tools: tools.clone(),
                delegation: delegation.clone(),
                ..Default::default()
            }),
            provider: json!({"id": "prov"}),
            model_entry: json!({"id": "text"}),
            registry: Arc::new(Registry::new()),
            tools: Vec::new(),
            configurations: Vec::new(),
            delegation: delegation.map(|delegation| DelegationBinding {
                max_generation: delegation.max_generation,
                max_children: delegation.max_children,
                targets: delegation
                    .targets
                    .iter()
                    .map(|target| resolved(target.clone()))
                    .collect(),
            }),
        })
    }

    #[test]
    fn refresh_inherits_the_current_registration_face() {
        let binding = workflow(&configuration("main", None), None);
        let inherited = refreshed_binding(&binding, &registry(&["alpha", "beta"]));
        assert_eq!(names(&inherited.configurations[0].tools), ["alpha", "beta"]);
        assert_eq!(inherited.available_hash, binding.available_hash);
        // 刷新只换解析面:省略的声明仍是省略(`null`),不因继承到名字而变成名单。
        assert!(inherited.configurations[0].configuration.tools.is_none());
        assert_eq!(
            crate::server::implementation::descriptor(&inherited)["configurations"]["main"]["tools"],
            Value::Null
        );

        // 注册面缩小:继承位置直接跟随,不拒绝刷新;声明仍是省略。
        let narrowed = refreshed_binding(&inherited, &registry(&["gamma"]));
        assert_eq!(names(&narrowed.configurations[0].tools), ["gamma"]);
        assert!(narrowed.configurations[0].configuration.tools.is_none());
        assert_eq!(narrowed.available_hash, binding.available_hash);

        // 显式空集合不继承新增名字:声明与哈希都按 `[]` 保持,不与省略合并。
        let disabled = workflow(&configuration("main", Some(Vec::new())), None);
        let refreshed = refreshed_binding(&disabled, &registry(&["alpha", "beta"]));
        assert!(refreshed.configurations[0].tools.is_empty());
        assert_eq!(
            refreshed.configurations[0].configuration.tools,
            Some(Vec::new())
        );
        assert_eq!(
            crate::server::implementation::descriptor(&refreshed)["configurations"]["main"]["tools"],
            json!([])
        );
        assert_eq!(refreshed.available_hash, disabled.available_hash);
        assert_ne!(disabled.available_hash, binding.available_hash);
    }

    #[test]
    fn refresh_drops_a_declared_name_the_registry_no_longer_lists() {
        let main = configuration("main", Some(vec!["alpha".into(), "beta".into()]));
        let target = configuration("helper", Some(vec!["alpha".into(), "gamma".into()]));
        let binding = workflow(&main, Some(&target));

        let refreshed = refreshed_binding(&binding, &registry(&["beta"]));
        assert_eq!(names(&refreshed.configurations[0].tools), ["beta"]);
        // 声明的名单不随求交结果回写:仍是原声明,哈希因此不动。
        assert_eq!(
            refreshed.configurations[0].configuration.tools,
            Some(vec!["alpha".into(), "beta".into()])
        );
        // 目标声明的 alpha/gamma 都已不在注册面:两者直接退出,刷新不拒绝。
        assert!(
            refreshed.delegation.as_ref().unwrap().targets[0]
                .tools
                .is_empty()
        );
        assert_eq!(refreshed.available_hash, binding.available_hash);
    }

    #[test]
    fn refresh_keeps_an_inherited_target_under_the_current_channel_face() {
        let target = configuration("helper", None);
        let binding = interactive(Some(vec!["alpha".into(), "beta".into()]), &target);
        let refreshed = refreshed_binding(&binding, &registry(&["alpha", "beta", "gamma"]));
        assert_eq!(names(&refreshed.tools), ["alpha", "beta"]);
        assert_eq!(
            names(&refreshed.delegation.as_ref().unwrap().targets[0].tools),
            ["alpha", "beta"]
        );

        // channel 面上消失的名字同时退出该 channel 与继承它的目标。
        let narrowed = refreshed_binding(&binding, &registry(&["beta", "gamma"]));
        assert_eq!(names(&narrowed.tools), ["beta"]);
        assert_eq!(
            names(&narrowed.delegation.as_ref().unwrap().targets[0].tools),
            ["beta"]
        );
        assert_eq!(narrowed.available_hash, binding.available_hash);
    }

    #[test]
    fn restoring_uses_the_original_snapshot_limit_or_serial_default() {
        let deployed = Channel::Interactive(InteractiveChannel {
            name: "chat".into(),
            max_concurrent_tools: Some(2),
            ..Default::default()
        });
        let restored =
            channel_from_snapshot(&deployed, &json!({"limits": {"maxConcurrentTools": 5}}))
                .unwrap();
        assert_eq!(restored.max_concurrent_tools(), Some(5));

        let legacy = channel_from_snapshot(&deployed, &json!({})).unwrap();
        assert_eq!(legacy.max_concurrent_tools(), Some(1));
    }
}

/// 公开配置面与有效用户工具面的对齐。MCP 刷新用例要换进程级传输槽,因此与
/// 被测入口同在 crate 内。
#[cfg(test)]
#[path = "configuration_tool_intersection_tests.rs"]
mod configuration_tool_intersection_tests;
