//! 公开 interactive channel 声明:主 conversation 配置与 followUp 队列上限。

use serde_json::Value;

use super::channel::RecallDeclaration;
use super::configuration::{ConfigurationDeclaration, InstructionPresets};
use super::delegation::{Delegation, define_delegation};
use super::generation_channel::valid_name;
use super::provider::{SAFE_INTEGER, split_model, valid_max_concurrent_tools};
use super::tool::normalize_deferred_tools;
use crate::errors::{Error, Result};

/// 一个主 conversation 的部署声明。
///
/// `instructions` 冻结进 conversation 的持久前缀消息;`timeout_ms` 从每条输入
/// 自身的接纳起算,`max_queued_inputs` 声明 followUp 队列容量(缺省不限),
/// `max_tool_calls` 声明一个 turn 的工具调用预算(缺省不限),
/// `max_concurrent_tools` 声明同一工具批的并发上限(缺省按 1),`tools` 声明本
/// channel 的用户工具上限(装配时与 server 级注册求交),`delegation` 声明
/// 受监督 child 目标与递归上限(缺省不启用委派系统工具)。
#[derive(Clone, Debug, Default)]
pub struct InteractiveChannel {
    pub name: String,
    pub version: String,
    /// `provider/model` 目录身份。
    pub model: String,
    pub instructions: String,
    /// 输出 token 上限;缺省时取目录模型上限。
    pub max_output_tokens: Option<u64>,
    /// 执行期限上限(毫秒);缺省不设期限。
    pub timeout_ms: Option<u64>,
    /// 同时排队的 followUp 上限;缺省不限。
    pub max_queued_inputs: Option<u64>,
    /// 模型调用宿主上限(供 `configuration.limits.maxModelCalls` 与受监督子对话使用);缺省不限。
    pub max_model_calls: Option<u64>,
    /// 一个 turn 内的工具调用上限;缺省不限。
    pub max_tool_calls: Option<u64>,
    /// 一个普通工具批的并发上限;缺省时有效值为 1。
    pub max_concurrent_tools: Option<u64>,
    /// 本 channel 的用户工具名上限;`None` 表示不启用任何用户工具。
    pub tools: Option<Vec<String>>,
    /// 本 channel 主 conversation 延迟展示的普通注册名;省略与 `[]` 均冻结为 `None`。
    pub deferred_tools: Option<Vec<String>>,
    /// 委派声明;`None` 表示本 channel 不暴露 conversation_* 系统工具。
    pub delegation: Option<Delegation>,
    /// 公开配置面声明;`None` 表示本 channel 不开放配置。
    ///
    /// 装配时冻结成 `{options, values}` 快照(`None` 保持 `None`),随后写进
    /// session 初始化记录;私有指令正文与目录不留在快照里。
    pub configuration: Option<Value>,
    /// 公开配置面声明的原始副本;装配按有效工具面重建公开面时读取。
    ///
    /// 快照已经丢掉了所需的声明细节(哪个选择器打开了 `tools`、开的是哪些
    /// 名字),而重建只能从声明开始,所以工厂在首次冻结前留一份。它含私有指令
    /// 正文与目录,Debug 因此不打印内容。
    pub configuration_declaration: ConfigurationDeclaration,
    /// 声明期捕获的私有指令预设正文;公开快照只留 `{label}`。
    ///
    /// 由 [`super::configuration::capture_instruction_presets`] 在冻结前填写。
    /// `main` 的系统前缀按输入固定的预设 id 从这里取正文,不写进日志。
    pub instruction_presets: InstructionPresets,
    /// 声明期捕获的 skills 目录与 `ids` 是否省略。公开快照与 Debug 都不含目录。
    pub knowledge: super::configuration::KnowledgeCapture,
    /// 可选已压缩历史召回策略;缺省与 `{ synthesis: false }` 均冻结为仅原文证据。
    pub recall: Option<RecallDeclaration>,
}

impl InteractiveChannel {
    pub fn kind(&self) -> &'static str {
        "interactive"
    }
}

/// 校验并冻结一份 interactive channel 声明。
pub fn define_interactive_channel(mut channel: InteractiveChannel) -> Result<InteractiveChannel> {
    if !valid_name(&channel.name) {
        return Err(Error::new("invalid-channel-id", 400));
    }
    if channel.version.is_empty() {
        return Err(Error::new("invalid-channel", 400));
    }
    split_model(&channel.model)?;
    if channel.max_output_tokens == Some(0) {
        return Err(Error::new("invalid-sampling", 400));
    }
    if !valid_limit(channel.timeout_ms)
        || !valid_limit(channel.max_queued_inputs)
        || !valid_limit(channel.max_model_calls)
        || !valid_limit(channel.max_tool_calls)
        || !valid_max_concurrent_tools(channel.max_concurrent_tools)
    {
        return Err(Error::new("invalid-limits", 400));
    }
    valid_tools(&channel.tools)?;
    channel.deferred_tools = normalize_deferred_tools(channel.deferred_tools)?;
    if let Some(delegation) = channel.delegation.take() {
        channel.delegation = Some(define_delegation(delegation)?);
    }
    let declaration = channel.configuration.take();
    let presets = super::configuration::capture_instruction_presets(declaration.as_ref());
    if !presets.is_empty() {
        channel.instruction_presets = presets;
    }
    super::configuration::adopt_knowledge(&mut channel.knowledge, declaration.as_ref());
    channel
        .configuration_declaration
        .adopt(declaration.as_ref());
    channel.configuration = super::configuration::freeze_surface(
        &super::Channel::Interactive(channel.clone()),
        declaration,
        None,
    )?;
    Ok(channel)
}

/// 声明过的限额必须是正的安全整数。
fn valid_limit(limit: Option<u64>) -> bool {
    limit.is_none_or(|value| (1..=SAFE_INTEGER).contains(&value))
}

/// 工具名声明:非空、唯一、各自是合法工具名;空列表是无效声明(缺省即无工具)。
fn valid_tools(tools: &Option<Vec<String>>) -> Result<()> {
    let Some(names) = tools else {
        return Ok(());
    };
    if names.is_empty()
        || names.iter().any(|name| !valid_tool_name(name))
        || names.len() != names.iter().collect::<std::collections::HashSet<_>>().len()
    {
        return Err(Error::new("invalid-channel", 400));
    }
    Ok(())
}

/// 工具名形状:字母数字起始,允许 `-`/`_`,至多 64 个字符。
pub(super) fn valid_tool_name(name: &str) -> bool {
    let mut chars = name.chars();
    let head = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    head && (1..=64).contains(&name.chars().count())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

#[cfg(test)]
mod tests {
    use super::{InteractiveChannel, define_interactive_channel};

    fn channel() -> InteractiveChannel {
        InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            ..Default::default()
        }
    }

    #[test]
    fn rejects_malformed_declarations() {
        let error = |value| define_interactive_channel(value).unwrap_err().code;
        let mut bad_name = channel();
        bad_name.name = "bad name".into();
        assert_eq!(error(bad_name), "invalid-channel-id");
        let mut empty_version = channel();
        empty_version.version = String::new();
        assert_eq!(error(empty_version), "invalid-channel");
        let mut bad_model = channel();
        bad_model.model = "prov".into();
        assert_eq!(error(bad_model), "invalid-model");
        let mut zero_sampling = channel();
        zero_sampling.max_output_tokens = Some(0);
        assert_eq!(error(zero_sampling), "invalid-sampling");
        let mut zero_queue = channel();
        zero_queue.max_queued_inputs = Some(0);
        assert_eq!(error(zero_queue), "invalid-limits");
        let mut zero_timeout = channel();
        zero_timeout.timeout_ms = Some(0);
        assert_eq!(error(zero_timeout), "invalid-limits");
        let mut zero_models = channel();
        zero_models.max_model_calls = Some(0);
        assert_eq!(error(zero_models), "invalid-limits");
    }

    #[test]
    fn accepts_a_complete_declaration() {
        let mut declared = channel();
        declared.timeout_ms = Some(5);
        declared.max_queued_inputs = Some(2);
        declared.max_model_calls = Some(3);
        declared.max_tool_calls = Some(4);
        declared.tools = Some(vec!["echo".into()]);
        let defined = define_interactive_channel(declared).unwrap();
        assert_eq!(defined.kind(), "interactive");
        assert_eq!(defined.timeout_ms, Some(5));
        assert_eq!(defined.max_queued_inputs, Some(2));
        assert_eq!(defined.max_model_calls, Some(3));
        assert_eq!(defined.max_tool_calls, Some(4));
        assert_eq!(defined.tools.as_deref(), Some(&["echo".to_owned()][..]));
    }

    #[test]
    fn rejects_malformed_tool_declarations() {
        let error = |tools| {
            let mut declared = channel();
            declared.tools = tools;
            define_interactive_channel(declared).unwrap_err().code
        };
        assert_eq!(error(Some(Vec::new())), "invalid-channel");
        assert_eq!(error(Some(vec!["bad tool".into()])), "invalid-channel");
        assert_eq!(
            error(Some(vec!["echo".into(), "echo".into()])),
            "invalid-channel"
        );
        let mut zero_budget = channel();
        zero_budget.max_tool_calls = Some(0);
        assert_eq!(
            define_interactive_channel(zero_budget).unwrap_err().code,
            "invalid-limits"
        );
    }
}
