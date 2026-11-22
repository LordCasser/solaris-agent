//! 公开 workflow channel 声明:命名采样配置加宿主程序回调。
//!
//! 回调签名引用公开句柄 [`WorkflowContext`],因此本模块依赖
//! [core/execution](../core/execution/workflow/README.md) 的句柄类型而不依赖
//! 其执行路径:校验与冻结仍只发生在装配期。

use std::collections::HashSet;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde_json::Value;

use super::channel::RecallDeclaration;
use super::delegation::{Delegation, define_delegation};
use super::generation_channel::valid_name;
use super::interactive_channel::valid_tool_name;
use super::provider::{SAFE_INTEGER, split_model, valid_max_concurrent_tools};
use super::tool::normalize_deferred_tools;
use crate::core::execution::WorkflowContext;
use crate::errors::{Error, Result};

/// `initial` 回调:把已接纳正文解析成流程状态;失败即 `invalid-input`。
pub type Initial = Arc<dyn Fn(&str) -> Result<Value> + Send + Sync>;
/// 同步业务进度投影声明;装配不求值。initial 与显式 save 均已接入原 checkpoint 批。
pub type Progress = Arc<dyn Fn(&Value) -> Result<Value> + Send + Sync>;
/// `advance` 回调:收当前检查点副本与本次调用的上下文,推进一个阶段。
///
/// 检查点副本的形状:`state` 是 `initial` 解析的业务输入状态,**此后永不改写**;
/// `save` 的每次调用把阶段结果**追加**为 `saved["1"]`、`saved["2"]`… 的下一个
/// 编号条目,而不是更新 `state`;`investigations`/`requests` 按稳定 key 存放,
/// `revision` 计数已提交变更。阶段进度只经上下文的 `save`/`finish` 提交;返回值不携带业务结果。
pub type Advance =
    Arc<dyn Fn(Value, WorkflowContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;
/// `read_output` 回调:用流程状态校验最终输出,返回交付给调用方的结果。
///
/// 两个参数在签名上同为 `&Value`,按调用顺序是`(输出, 状态)`:第一个是
/// `finish` 收到的候选输出,第二个是 initial 锚定的业务输入状态。
pub type ValidateOutput = Arc<dyn Fn(&Value, &Value) -> Result<Value> + Send + Sync>;

/// 一个冻结的命名采样配置。
///
/// `model`/`max_output_tokens` 与 channel 一样进入请求冻结;声明了 `end` 的
/// 配置才能承载调查,调查的工具循环提供 `tools` 加注入的系统工具。
#[derive(Clone, Debug, Default)]
pub struct WorkflowConfiguration {
    pub name: String,
    /// `provider/model` 目录身份。
    pub model: String,
    pub instructions: String,
    /// `sampling.maxOutputTokens`;缺省取目录模型上限。
    pub max_output_tokens: Option<u64>,
    /// 用户工具声明的三态:`None` 是省略,装配时继承可继承面;`Some([])` 是
    /// 显式空集合,没有用户工具;`Some(names)` 与可继承面求交。装配解析这份
    /// 声明;本对象只冻结声明本身。
    pub tools: Option<Vec<String>>,
    /// 延迟展示的普通注册名;省略与 `[]` 均冻结为 `None`。
    pub deferred_tools: Option<Vec<String>>,
    /// 调查结束候选的参数 schema;缺失的调查无法按合同完成。
    pub end: Option<Value>,
}

/// 一个程序驱动的 workflow channel 声明。
///
/// `max_model_calls` 约束一条调查的模型轮次、`max_tool_calls` 约束它的工具
/// 调用(各自缺省不限),`max_concurrent_tools` 约束一个普通工具批(缺省按 1):
/// 缺失 `end` 的纠正循环与 `end` 始终不被允许的循环,
/// 只有声明了上限才会被截断。F6 不声明 queueing 等其他执行限额。
/// `delegation` 声明受监督 child 目标与递归上限(缺省不声明),规则与 interactive
/// 共用同一份 `define_delegation`。声明后调查是该树第 0 代父级(协调工具注入、
/// 创建/等待/join/级联与恢复收束),见 [README](README.md)。
#[derive(Clone)]
pub struct WorkflowChannel {
    pub name: String,
    pub version: String,
    /// 命名配置:装配时逐个解析 provider、模型条目与用户工具声明。
    pub configurations: Vec<WorkflowConfiguration>,
    /// 一条调查的模型轮次上限;缺省不限。
    pub max_model_calls: Option<u64>,
    /// 一条调查的工具调用上限;缺省不限。
    pub max_tool_calls: Option<u64>,
    /// 一个普通工具批的并发上限;缺省时有效值为 1。
    pub max_concurrent_tools: Option<u64>,
    /// 一条输入的期限(毫秒),从该输入自己的接纳起算;缺省不设期限。
    ///
    /// 显式续行按新接纳时刻重算,不继承原输入的 `deadlineAt`。同输入恢复沿用
    /// 记录上已经写下的期限,不因重启重新计时。
    pub timeout_ms: Option<u64>,
    pub initial: Initial,
    /// 可选同步业务投影;`None` 表示未声明,不在装配时调用。
    pub progress: Option<Progress>,
    pub advance: Advance,
    pub read_output: Option<ValidateOutput>,
    /// 委派声明;与 interactive 的 `delegation` 同形、同一套校验规则。
    pub delegation: Option<Delegation>,
    /// 公开配置面声明;`None` 表示本 channel 不开放配置。
    ///
    /// 装配时冻结成 `{options, values}` 快照(`None` 保持 `None`),随后写进
    /// session 初始化记录;私有指令正文与目录不留在快照里。
    pub configuration: Option<Value>,
    /// 公开配置面声明的原始副本;装配按有效工具面重建公开面时读取。
    ///
    /// 命名配置省略 `tools` 时它的继承面只有装配知道,声明期的快照因此没有
    /// 那个 `tools` 选项;重建只能从声明开始,所以工厂在首次冻结前留一份。
    pub configuration_declaration: super::configuration::ConfigurationDeclaration,
    /// 声明期捕获的 skills 目录与 `ids` 是否省略。公开快照与 Debug 都不含目录。
    pub knowledge: super::configuration::KnowledgeCapture,
    /// 可选已压缩历史召回策略;缺省与 `{ synthesis: false }` 均冻结为仅原文证据。
    pub recall: Option<RecallDeclaration>,
}

impl WorkflowChannel {
    pub fn kind(&self) -> &'static str {
        "workflow"
    }

    /// 按名字取一个命名配置。
    pub fn configuration(&self, name: &str) -> Option<&WorkflowConfiguration> {
        self.configurations
            .iter()
            .find(|configuration| configuration.name == name)
    }

    /// 本 channel 的委派声明;未声明为 `None`。
    pub fn delegation(&self) -> Option<&Delegation> {
        self.delegation.as_ref()
    }
}

impl std::fmt::Debug for WorkflowChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowChannel")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("configurations", &self.configurations)
            .field("max_concurrent_tools", &self.max_concurrent_tools)
            .field("timeout_ms", &self.timeout_ms)
            .field("delegation", &self.delegation)
            .field("progress", &self.progress.is_some())
            .field("read_output", &self.read_output.is_some())
            .field("configuration", &self.configuration)
            .finish_non_exhaustive()
    }
}

/// 校验并冻结一份 workflow channel 声明。
pub fn define_workflow_channel(mut channel: WorkflowChannel) -> Result<WorkflowChannel> {
    if !valid_name(&channel.name) {
        return Err(Error::new("invalid-channel-id", 400));
    }
    if channel.version.is_empty() || channel.configurations.is_empty() {
        return Err(invalid());
    }
    if !valid_limit(channel.timeout_ms)
        || !valid_limit(channel.max_model_calls)
        || !valid_limit(channel.max_tool_calls)
        || !valid_max_concurrent_tools(channel.max_concurrent_tools)
    {
        return Err(Error::new("invalid-limits", 400));
    }
    // 委派声明先于命名配置冻结:基准实现本身不规定两者的先后(TS 先读配置、
    // Python 先解析委派),这里取一份固定次序,只影响"同时有两处错误"时
    // 报出的 code。规则复用 interactive 用的那一份 `define_delegation`,
    // 不在此复制目标形状规则。
    if let Some(declared) = channel.delegation.take() {
        channel.delegation = Some(define_delegation(declared)?);
    }
    freeze_configurations(&mut channel.configurations)?;
    let declaration = channel.configuration.take();
    super::configuration::adopt_knowledge(&mut channel.knowledge, declaration.as_ref());
    channel
        .configuration_declaration
        .adopt(declaration.as_ref());
    channel.configuration = super::configuration::freeze_surface(
        &super::Channel::Workflow(channel.clone()),
        declaration,
        None,
    )?;
    Ok(channel)
}

/// 冻结一批命名采样配置:名字合法且唯一,每个配置按目录与 schema 校验。
///
/// loop channel 沿用同一批配置形状(见 [loop_channel](loop_channel.rs)),
/// 因此这条规则只有这一处。
pub(crate) fn freeze_configurations(configurations: &mut [WorkflowConfiguration]) -> Result<()> {
    if configurations.is_empty() {
        return Err(invalid());
    }
    let mut names = HashSet::new();
    for configuration in configurations {
        if !valid_name(&configuration.name) || !names.insert(configuration.name.clone()) {
            return Err(invalid());
        }
        frozen(configuration)?;
    }
    Ok(())
}

/// 声明过的限额必须是正的安全整数;缺省不限。
pub(crate) fn valid_limit(limit: Option<u64>) -> bool {
    limit.is_none_or(|value| (1..=SAFE_INTEGER).contains(&value))
}

/// 冻结一个命名配置:目录身份、采样上限、工具声明与结束候选 schema。
///
/// 委派目标配置(definitions/delegation.rs)复用同一套规则,因此对兄弟模块
/// 可见。工具声明是三态:省略(`None`)与显式空集合(`Some([])`)都合法,
/// 显式名单只校验形状,未注册名留给装配按注册面解析。
pub(super) fn frozen(configuration: &mut WorkflowConfiguration) -> Result<()> {
    split_model(&configuration.model)?;
    if configuration
        .max_output_tokens
        .is_some_and(|limit| limit == 0 || limit > SAFE_INTEGER)
    {
        return Err(Error::new("invalid-sampling", 400));
    }
    if let Some(names) = &configuration.tools {
        let unique = names.iter().collect::<HashSet<_>>().len() == names.len();
        if !unique || names.iter().any(|name| !valid_tool_name(name)) {
            return Err(invalid());
        }
    }
    configuration.deferred_tools = normalize_deferred_tools(configuration.deferred_tools.take())?;
    match &configuration.end {
        Some(end) if !end.is_object() || end["type"] != "object" => Err(invalid()),
        _ => Ok(()),
    }
}

fn invalid() -> Error {
    Error::new("invalid-channel", 400)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::{Initial, WorkflowChannel, WorkflowConfiguration, define_workflow_channel};

    fn advance() -> super::Advance {
        Arc::new(|_state, _context| Box::pin(async { Ok(()) }))
    }

    fn initial() -> Initial {
        Arc::new(|content: &str| Ok(json!({"content": content})))
    }

    fn configuration(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }
    }

    fn channel(configurations: Vec<WorkflowConfiguration>) -> WorkflowChannel {
        WorkflowChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "flow".into(),
            version: "1".into(),
            configurations,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: initial(),
            advance: advance(),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        }
    }

    fn error(declared: WorkflowChannel) -> String {
        define_workflow_channel(declared).unwrap_err().code
    }

    #[test]
    fn rejects_malformed_declarations() {
        let mut bad_name = channel(vec![configuration("probe")]);
        bad_name.name = "-flow".into();
        assert_eq!(error(bad_name), "invalid-channel-id");
        let mut empty_version = channel(vec![configuration("probe")]);
        empty_version.version = String::new();
        assert_eq!(error(empty_version), "invalid-channel");
        assert_eq!(error(channel(Vec::new())), "invalid-channel");
        assert_eq!(
            error(channel(vec![configuration("bad name")])),
            "invalid-channel"
        );
        assert_eq!(
            error(channel(vec![
                configuration("probe"),
                configuration("probe")
            ])),
            "invalid-channel"
        );
        let mut bad_model = configuration("probe");
        bad_model.model = "prov".into();
        assert_eq!(error(channel(vec![bad_model])), "invalid-model");
        let mut zero_sampling = configuration("probe");
        zero_sampling.max_output_tokens = Some(0);
        assert_eq!(error(channel(vec![zero_sampling])), "invalid-sampling");
        let mut string_end = configuration("probe");
        string_end.end = Some(json!({"type": "string"}));
        assert_eq!(error(channel(vec![string_end])), "invalid-channel");
        let mut duplicated_tools = configuration("probe");
        duplicated_tools.tools = Some(vec!["fetch".into(), "fetch".into()]);
        assert_eq!(error(channel(vec![duplicated_tools])), "invalid-channel");
        let mut zero_model = channel(vec![configuration("probe")]);
        zero_model.max_model_calls = Some(0);
        assert_eq!(error(zero_model), "invalid-limits");
        let mut zero_tools = channel(vec![configuration("probe")]);
        zero_tools.max_tool_calls = Some(0);
        assert_eq!(error(zero_tools), "invalid-limits");
        let mut zero_timeout = channel(vec![configuration("probe")]);
        zero_timeout.timeout_ms = Some(0);
        assert_eq!(error(zero_timeout), "invalid-limits");
    }

    #[test]
    fn accepts_a_complete_declaration() {
        let mut probe = configuration("probe");
        probe.max_output_tokens = Some(64);
        probe.tools = Some(vec!["fetch".into()]);
        probe.end = Some(json!({"type": "object"}));
        let mut declared = channel(vec![probe, configuration("ask")]);
        declared.timeout_ms = Some(30_000);
        let defined = define_workflow_channel(declared).unwrap();
        assert_eq!(defined.kind(), "workflow");
        assert_eq!(defined.timeout_ms, Some(30_000));
        assert_eq!(
            defined.configuration("probe").unwrap().max_output_tokens,
            Some(64)
        );
        assert!(
            defined.configuration("ask").unwrap().tools.is_none(),
            "省略 tools 保持省略,不冻结成显式空集合"
        );
        assert!(defined.configuration("nope").is_none());
    }
}
