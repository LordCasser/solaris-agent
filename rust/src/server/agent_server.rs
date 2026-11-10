//! 装配校验与 `AgentServer`:跨 session 的进程内运行时。
//!
//! 装配即取得数据卷所有权;session 按 (channel, sessionId) 惰性冷加载(空日志
//! 新建,已有日志重放恢复并按持久归属核对),`recover` 显式收尾中断输入,
//! `close` 先结算全部在途执行再关闭全部 Journal 并释放卷所有权。
//! open/list/delete 与并发许可未实现。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Value, json};

use super::options::ServerOptions;
use crate::core::conversation::init_changes;
use crate::core::tool::{Registry, build_registry, channel_tools};
use crate::definitions::provider::SAFE_INTEGER;
use crate::definitions::{
    Channel, ToolDefinition, WorkflowChannel, define_channel, split_model, validate_provider,
};
use crate::errors::{Error, Result};
use crate::llm::{ChatCompletions, Protocol};
use crate::session::{
    Authorize, DelegationBinding, ResolveCredential, ResolvedConfiguration, Session, SessionParts,
    require_authority,
};
use crate::storage::{Journal, VolumeLock};
use crate::util::{is_uuid, now};

/// 一个 channel 的目录绑定:冻结的声明、provider、所选模型条目与有效用户工具。
#[derive(Clone)]
pub(crate) struct Binding {
    pub channel: Channel,
    pub provider: Value,
    pub model_entry: Value,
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
    bindings: HashMap<String, Binding>,
    authorize: Authorize,
    resolve_credential: ResolveCredential,
    protocol: Arc<dyn Protocol>,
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
        let registry = build_registry(options.registered_tools)?;
        let bindings = bindings(&catalog, options.channels, &registry)?;
        std::fs::create_dir_all(&options.data_dir)?;
        let lock = VolumeLock::acquire(&options.data_dir)?;
        Ok(Self {
            data_dir: options.data_dir,
            bindings,
            authorize: options.authorize,
            resolve_credential: options.resolve_credential,
            protocol: options
                .protocol
                .unwrap_or_else(|| Arc::new(ChatCompletions)),
            sessions: Mutex::new(HashMap::new()),
            lock,
        })
    }

    /// 创建 session,或按原 (channel, sessionId) 返回内存中已登记的原对象。
    ///
    /// 日志为空表示首次创建:把主体归属随初始化记录一起持久化后再返回;已有
    /// 日志则先核对持久化记录的 channel 与归属,再冷重放恢复——已收尾 input
    /// 保留原结果,未收尾 input 等待 `recover`。归属不符是 `forbidden` 403,
    /// 不泄露该 session 是否存在;记录里的 channel 与请求不符是 `corrupt-session`。
    pub async fn create_session(
        &self,
        channel: &str,
        session_id: &str,
        principal: Value,
    ) -> Result<Arc<Session>> {
        let binding = self
            .bindings
            .get(channel)
            .ok_or_else(|| Error::new("unknown-channel", 404))?;
        if !is_uuid(session_id) {
            return Err(Error::new("invalid-session-id", 400));
        }
        require_authority(&self.authorize, "create", channel, session_id, &principal)?;
        let key: SessionKey = (channel.to_owned(), session_id.to_owned());
        let mut sessions = self.registry();
        if let Some(existing) = sessions.get(&key) {
            verify_logged(existing.session_record().as_ref(), channel, &principal)?;
            return Ok(Arc::clone(existing));
        }
        let journal = Journal::open(
            self.data_dir
                .join(channel)
                .join(format!("{session_id}.jsonl")),
        )?;
        let session = if journal.seq() == 0 {
            Arc::new(self.initialize(binding, session_id, &principal, journal)?)
        } else {
            let session_record = journal.records().get("session").cloned();
            verify_logged(session_record.as_ref(), channel, &principal)?;
            let mut frozen_binding = binding.clone();
            frozen_binding.channel = channel_from_snapshot(
                &frozen_binding.channel,
                session_record.as_ref().ok_or_else(corrupt_session)?,
            )?;
            Arc::new(Session::restore(self.parts(
                &frozen_binding,
                session_id,
                &principal,
                journal,
            ))?)
        };
        // loop 的唤醒回调需要 session 自己的句柄;收养阶段不装定时器。
        Session::attach(&session);
        sessions.insert(key, Arc::clone(&session));
        Ok(session)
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
        self.lock.close();
    }

    /// 新建:先持久化 session 初始化记录(含主体归属),再在其上建立活跃 session。
    ///
    /// interactive 的初始化批次同时写入主 conversation 记录与它的 0 号前缀
    /// 消息(围栏加声明指令),因此第一条输入被接纳时历史已经完整。
    fn initialize(
        &self,
        binding: &Binding,
        session_id: &str,
        principal: &Value,
        mut journal: Journal,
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
        let mut changes = vec![json!({
            "id": "session",
            "value": session_snapshot,
        })];
        if binding.channel.is_interactive() {
            changes.extend(init_changes(binding.channel.instructions()));
        }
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
            journal,
            protocol: Arc::clone(&self.protocol),
            authorize: Arc::clone(&self.authorize),
            resolve_credential: Arc::clone(&self.resolve_credential),
            principal: principal.clone(),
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
    for name in [
        "end",
        "read_artifact",
        "conversation_create",
        "conversation_observe",
        "conversation_cancel",
        "conversation_message",
    ] {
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
    let record = record
        .filter(|record| record.is_object())
        .ok_or_else(corrupt_session)?;
    if record["channel"].as_str() != Some(channel) {
        return Err(corrupt_session());
    }
    let owner = principal_key(&record["owner"]);
    if owner.is_some() && owner != principal_key(principal) {
        return Err(Error::new("forbidden", 403));
    }
    Ok(())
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
/// 模型:它的每个命名配置各自解析 provider、模型条目与用户工具。
fn bindings(
    catalog: &HashMap<String, Value>,
    channels: Vec<Channel>,
    registry: &Registry,
) -> Result<HashMap<String, Binding>> {
    let mut bindings: HashMap<String, Binding> = HashMap::new();
    for channel in channels {
        let defined = define_channel(channel)?;
        if bindings.contains_key(defined.name()) {
            return Err(Error::new("invalid-channel-id", 400));
        }
        let binding = bind(catalog, defined, registry)?;
        bindings.insert(binding.channel.name().to_owned(), binding);
    }
    Ok(bindings)
}

/// 单个 channel 的目录绑定:provider 声明、所选模型条目与有效用户工具。
///
/// 检查点驱动的流程 kind(workflow 与 loop)没有 channel 级模型:它们的每个
/// 命名配置各自解析 provider、模型条目与用户工具,因此按 [`Channel::flow`]
/// 读到的那份声明绑定。
fn bind(
    catalog: &HashMap<String, Value>,
    channel: Channel,
    registry: &Registry,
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
            channel_tools(channel.tool_names(), registry)?
        } else {
            Vec::new()
        };
        let delegation = channel
            .delegation()
            .map(|declared| delegation_binding(catalog, declared, registry))
            .transpose()?;
        return Ok(Binding {
            channel,
            provider: provider.clone(),
            model_entry: entry,
            tools,
            configurations: Vec::new(),
            delegation,
        });
    };
    let configurations = configurations(catalog, &flow, registry)?;
    // 流程 kind 的委派绑定逐 target 走同一个 [`delegation_binding`]:调查因此与
    // 主 conversation 用同一套协调机制,而不是第二套。
    let delegation = channel
        .delegation()
        .map(|declared| delegation_binding(catalog, declared, registry))
        .transpose()?;
    Ok(Binding {
        channel,
        provider: Value::Null,
        model_entry: Value::Null,
        tools: Vec::new(),
        configurations,
        delegation,
    })
}

/// interactive 委派目标的绑定:每个目标解析自己的 provider、模型与用户工具。
fn delegation_binding(
    catalog: &HashMap<String, Value>,
    declared: &crate::definitions::Delegation,
    registry: &Registry,
) -> Result<DelegationBinding> {
    let mut targets = Vec::new();
    for target in &declared.targets {
        let (provider_id, model_id) = split_model(&target.model)?;
        let provider = catalog
            .get(provider_id)
            .ok_or_else(|| Error::new("unknown-provider", 400))?;
        targets.push(ResolvedConfiguration {
            configuration: target.clone(),
            provider: provider.clone(),
            model_entry: model_entry(provider, model_id)?,
            tools: channel_tools(&target.tools, registry)?,
        });
    }
    Ok(DelegationBinding {
        max_generation: declared.max_generation,
        max_children: declared.max_children,
        targets,
    })
}

/// workflow 命名配置的绑定:每个配置解析自己的 provider、模型与用户工具。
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
        resolved.push(ResolvedConfiguration {
            configuration: configuration.clone(),
            provider: provider.clone(),
            model_entry: model_entry(provider, model_id)?,
            tools: channel_tools(&configuration.tools, registry)?,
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
    use serde_json::json;

    use super::channel_from_snapshot;
    use crate::definitions::{Channel, InteractiveChannel};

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
