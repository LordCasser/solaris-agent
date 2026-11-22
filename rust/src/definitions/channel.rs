//! 四类 channel 声明的统一值:装配与服务按 kind 分派输入语义。

use serde_json::Value;

use super::generation_channel::{GenerationChannel, ReadOutput, define_generation_channel};
use super::interactive_channel::{InteractiveChannel, define_interactive_channel};
use super::loop_channel::LoopChannel;
use super::workflow_channel::{WorkflowChannel, define_workflow_channel};
use crate::errors::Result;

/// 宿主对已压缩历史召回的合成策略声明。缺省或 `{ synthesis: false }` 均冻结为仅原文证据。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecallDeclaration {
    pub synthesis: bool,
}

/// 一份已冻结的 channel 声明。
///
/// 四种 kind 共享 name/version;差别在输入语义:generation 只接纳一条输入,
/// interactive 持一条主 conversation 并排队 followUp,workflow 由宿主程序按
/// 检查点推进并带自己的命名采样配置,loop 在固定时点上重复推进同一条流程声明。
/// `Workflow` 与 `Loop` 同属"检查点驱动的流程 kind"([`Channel::is_flow`]):
/// 一轮 loop 就是一条普通 workflow 输入,所以装配与执行链按同一批访问器读它们
/// 的命名配置与回调声明;装配仅保留 progress 的原 Arc,不求值;
/// 间隔与轮次归属只在 session 侧的调度里。
#[derive(Clone, Debug)]
pub enum Channel {
    Generation(GenerationChannel),
    Interactive(InteractiveChannel),
    Workflow(WorkflowChannel),
    Loop(LoopChannel),
}

impl Channel {
    pub fn name(&self) -> &str {
        match self {
            Self::Generation(channel) => &channel.name,
            Self::Interactive(channel) => &channel.name,
            Self::Workflow(channel) => &channel.name,
            Self::Loop(channel) => &channel.name,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Generation(channel) => channel.kind(),
            Self::Interactive(channel) => channel.kind(),
            Self::Workflow(channel) => channel.kind(),
            Self::Loop(channel) => channel.kind(),
        }
    }

    /// interactive 持主 conversation 并按 turn 推进。
    pub fn is_interactive(&self) -> bool {
        matches!(self, Self::Interactive(_))
    }

    /// workflow 由宿主程序按检查点推进,采样身份在各命名配置里。
    pub fn is_workflow(&self) -> bool {
        matches!(self, Self::Workflow(_))
    }

    /// loop 在固定时点上重复推进流程轮次。
    pub fn is_loop(&self) -> bool {
        matches!(self, Self::Loop(_))
    }

    /// 检查点驱动的两种 kind:输入带自己的检查点与隔离调查,不持主 conversation。
    pub fn is_flow(&self) -> bool {
        matches!(self, Self::Workflow(_) | Self::Loop(_))
    }

    /// workflow 声明;其他 kind 没有。
    pub fn workflow(&self) -> Option<&WorkflowChannel> {
        match self {
            Self::Workflow(channel) => Some(channel),
            _ => None,
        }
    }

    /// loop 声明;其他 kind 没有。`interval_ms` 与单轮期限由 session 侧调度消费。
    pub fn loop_channel(&self) -> Option<&LoopChannel> {
        match self {
            Self::Loop(channel) => Some(channel),
            _ => None,
        }
    }

    /// 执行链与装配需要的流程声明:workflow 用自己的,loop 投影出同形的一个。
    ///
    /// 一轮 loop 就是一条普通 workflow 输入——命名配置、调查限额与回调声明的
    /// 形状完全一致,所以执行链只读这一种类型。间隔与单轮期限是调度事实,不在这
    /// 份投影里。只在装配与每轮驱动起点各克隆一次(浅拷贝 Arc 与 Vec)。
    pub fn flow(&self) -> Option<WorkflowChannel> {
        match self {
            Self::Workflow(channel) => Some(channel.clone()),
            Self::Loop(channel) => Some(channel.as_workflow()),
            _ => None,
        }
    }

    /// channel 声明的委派目标;generation 没有。
    ///
    /// interactive 挂在主 conversation 上,workflow 与 loop 挂在每轮的调查上,
    /// 三者同形,因此装配与访问按这一个入口读(见各 kind 的 `delegation` 字段)。
    pub fn delegation(&self) -> Option<&super::delegation::Delegation> {
        match self {
            Self::Interactive(channel) => channel.delegation.as_ref(),
            Self::Workflow(channel) => channel.delegation(),
            Self::Loop(channel) => channel.delegation.as_ref(),
            Self::Generation(_) => None,
        }
    }

    /// 声明期捕获的 skills 目录。`ids` 为 `None` 表示省略,由新 session 扫描补齐。
    pub(crate) fn knowledge(&self) -> &super::configuration::KnowledgeCapture {
        match self {
            Self::Generation(channel) => &channel.knowledge,
            Self::Interactive(channel) => &channel.knowledge,
            Self::Workflow(channel) => &channel.knowledge,
            Self::Loop(channel) => &channel.knowledge,
        }
    }

    /// 公开配置面快照 `{options, values}`;未声明配置的 channel 没有。
    ///
    /// 快照在 `define_*_channel` 冻结时定形(私有指令正文与 knowledge 目录已
    /// 被剔除),创建 session 时原样写进初始化记录;之后读取不再看当前 channel。
    pub fn configuration(&self) -> Option<&Value> {
        match self {
            Self::Generation(channel) => channel.configuration.as_ref(),
            Self::Interactive(channel) => channel.configuration.as_ref(),
            Self::Workflow(channel) => channel.configuration.as_ref(),
            Self::Loop(channel) => channel.configuration.as_ref(),
        }
    }

    /// 公开配置面声明的原文;装配按有效工具面重建公开面时读取。
    ///
    /// generation 没有工具选择器,它的冻结面与有效面无关,因此工厂不保留原文。
    pub(crate) fn declared_configuration(&self) -> Option<&Value> {
        match self {
            Self::Generation(_) => None,
            Self::Interactive(channel) => channel.configuration_declaration.get(),
            Self::Workflow(channel) => channel.configuration_declaration.get(),
            Self::Loop(channel) => channel.configuration_declaration.get(),
        }
    }

    /// 用装配后重建的公开快照替换当前 channel 的面。
    ///
    /// 只改这份采纳副本;声明原文与声明期快照都不动,已在 session 记录里的
    /// 创建快照也不受影响。
    pub(crate) fn set_configuration(&mut self, surface: Option<Value>) {
        match self {
            Self::Generation(channel) => channel.configuration = surface,
            Self::Interactive(channel) => channel.configuration = surface,
            Self::Workflow(channel) => channel.configuration = surface,
            Self::Loop(channel) => channel.configuration = surface,
        }
    }

    /// channel 级采样模型键;流程 kind 的模型在各命名配置里,因此没有。
    pub fn model(&self) -> Option<&str> {
        match self {
            Self::Generation(channel) => Some(&channel.model),
            Self::Interactive(channel) => Some(&channel.model),
            Self::Workflow(_) | Self::Loop(_) => None,
        }
    }

    /// channel 级声明指令;流程 kind 没有(每条调查的前缀自带配置指令)。
    pub fn instructions(&self) -> &str {
        match self {
            Self::Generation(channel) => &channel.instructions,
            Self::Interactive(channel) => &channel.instructions,
            Self::Workflow(_) | Self::Loop(_) => "",
        }
    }

    /// 声明期捕获的私有指令预设正文。
    ///
    /// 只有 `generate`/`main` 的系统前缀会按输入固定的预设 id 重建,所以只有
    /// generation 与 interactive 保留这份表;流程 kind 的选择器是命名配置,
    /// 请求前缀本来就取自该配置的声明指令。
    pub(crate) fn instruction_preset(&self, selector: &str, preset: &str) -> Option<&str> {
        match self {
            Self::Generation(channel) => channel.instruction_presets.text(selector, preset),
            Self::Interactive(channel) => channel.instruction_presets.text(selector, preset),
            Self::Workflow(_) | Self::Loop(_) => None,
        }
    }

    pub fn max_output_tokens(&self) -> Option<u64> {
        match self {
            Self::Generation(channel) => channel.max_output_tokens,
            Self::Interactive(channel) => channel.max_output_tokens,
            Self::Workflow(_) | Self::Loop(_) => None,
        }
    }

    /// 期限上限(毫秒)。generation/interactive/workflow 从每条输入自己的接纳起算
    /// (workflow 的显式续行按新接纳时刻重算),loop 从**每一轮**接纳起算。
    pub fn timeout_ms(&self) -> Option<u64> {
        match self {
            Self::Generation(channel) => channel.timeout_ms,
            Self::Interactive(channel) => channel.timeout_ms,
            Self::Loop(channel) => channel.timeout_ms,
            Self::Workflow(channel) => channel.timeout_ms,
        }
    }

    /// followUp 队列容量;只有 interactive 可声明。
    pub fn max_queued_inputs(&self) -> Option<u64> {
        match self {
            Self::Generation(_) | Self::Workflow(_) | Self::Loop(_) => None,
            Self::Interactive(channel) => channel.max_queued_inputs,
        }
    }

    /// 一个 turn(或一条调查)的工具调用上限;interactive 与流程 kind 可声明。
    pub fn max_tool_calls(&self) -> Option<u64> {
        match self {
            Self::Generation(_) => None,
            Self::Interactive(channel) => channel.max_tool_calls,
            Self::Workflow(channel) => channel.max_tool_calls,
            Self::Loop(channel) => channel.max_tool_calls,
        }
    }

    /// 一个普通工具批的有效并发上限;缺省按 1, generation 不适用。
    pub fn max_concurrent_tools(&self) -> Option<u64> {
        match self {
            Self::Generation(_) => None,
            Self::Interactive(channel) => Some(channel.max_concurrent_tools.unwrap_or(1)),
            Self::Workflow(channel) => Some(channel.max_concurrent_tools.unwrap_or(1)),
            Self::Loop(channel) => Some(channel.max_concurrent_tools.unwrap_or(1)),
        }
    }

    /// 用 session 原快照恢复已声明 kind 的并发上限。
    pub(crate) fn set_max_concurrent_tools(&mut self, value: u64) {
        match self {
            Self::Generation(_) => {}
            Self::Interactive(channel) => channel.max_concurrent_tools = Some(value),
            Self::Workflow(channel) => channel.max_concurrent_tools = Some(value),
            Self::Loop(channel) => channel.max_concurrent_tools = Some(value),
        }
    }

    /// 本 channel 冻结的已压缩历史召回策略;缺省或 generation 恒为 `{ synthesis: false }`。
    pub fn recall(&self) -> RecallDeclaration {
        match self {
            Self::Generation(_) => RecallDeclaration { synthesis: false },
            Self::Interactive(channel) => channel.recall.unwrap_or_default(),
            Self::Workflow(channel) => channel.recall.unwrap_or_default(),
            Self::Loop(channel) => channel.recall.unwrap_or_default(),
        }
    }

    /// 用 session 原快照恢复召回策略。
    pub(crate) fn set_recall(&mut self, value: RecallDeclaration) {
        match self {
            Self::Generation(_) => {}
            Self::Interactive(channel) => channel.recall = Some(value),
            Self::Workflow(channel) => channel.recall = Some(value),
            Self::Loop(channel) => channel.recall = Some(value),
        }
    }

    /// 一条对话的模型轮次宿主上限;非 generation kind 可声明。
    pub fn max_model_calls(&self) -> Option<u64> {
        match self {
            Self::Generation(_) => None,
            Self::Interactive(channel) => channel.max_model_calls,
            Self::Workflow(channel) => channel.max_model_calls,
            Self::Loop(channel) => channel.max_model_calls,
        }
    }

    /// 本 channel 声明的 channel 级用户工具名;缺省(或非 interactive)为空。
    ///
    /// 流程 kind 的工具在各命名配置里,装配时逐个解析,因此这里为空。
    pub fn tool_names(&self) -> &[String] {
        match self {
            Self::Generation(_) | Self::Workflow(_) | Self::Loop(_) => &[],
            Self::Interactive(channel) => channel.tools.as_deref().unwrap_or(&[]),
        }
    }

    /// 本 channel 声明的 channel 级延迟展示名单;省略、空名单或非 interactive 为 `None`。
    pub fn deferred_tools(&self) -> Option<&[String]> {
        match self {
            Self::Generation(_) | Self::Workflow(_) | Self::Loop(_) => None,
            Self::Interactive(channel) => channel.deferred_tools.as_deref(),
        }
    }

    /// generation 的输出校验回调;流程 kind 的校验在 [`Channel::validate_output`]。
    pub fn read_output(&self) -> Option<&ReadOutput> {
        match self {
            Self::Generation(channel) => channel.read_output.as_ref(),
            Self::Interactive(_) | Self::Workflow(_) | Self::Loop(_) => None,
        }
    }
}

impl From<GenerationChannel> for Channel {
    fn from(channel: GenerationChannel) -> Self {
        Self::Generation(channel)
    }
}

impl From<InteractiveChannel> for Channel {
    fn from(channel: InteractiveChannel) -> Self {
        Self::Interactive(channel)
    }
}

impl From<WorkflowChannel> for Channel {
    fn from(channel: WorkflowChannel) -> Self {
        Self::Workflow(channel)
    }
}

impl From<LoopChannel> for Channel {
    fn from(channel: LoopChannel) -> Self {
        Self::Loop(channel)
    }
}

/// 按 kind 校验并冻结一份声明;装配路径用它把未校验的声明变成绑定。
pub(crate) fn define_channel(channel: Channel) -> Result<Channel> {
    match channel {
        Channel::Generation(declared) => {
            define_generation_channel(declared).map(Channel::Generation)
        }
        Channel::Interactive(declared) => {
            define_interactive_channel(declared).map(Channel::Interactive)
        }
        Channel::Workflow(declared) => define_workflow_channel(declared).map(Channel::Workflow),
        Channel::Loop(declared) => {
            super::loop_channel::define_loop_channel(declared).map(Channel::Loop)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::{Channel, define_channel};
    use crate::definitions::generation_channel::GenerationChannel;
    use crate::definitions::interactive_channel::InteractiveChannel;
    use crate::definitions::loop_channel::LoopChannel;
    use crate::definitions::workflow_channel::{WorkflowChannel, WorkflowConfiguration};

    fn generation() -> Channel {
        Channel::Generation(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "answer".into(),
            ..Default::default()
        })
    }

    fn interactive() -> Channel {
        Channel::Interactive(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "chat".into(),
            max_queued_inputs: Some(2),
            ..Default::default()
        })
    }

    fn configuration(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }
    }

    fn workflow() -> Channel {
        Channel::Workflow(WorkflowChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![configuration("probe")],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|content: &str| Ok(json!(content))),
            advance: Arc::new(|_state, _context| Box::pin(async { Ok(()) })),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
    }

    fn looped() -> Channel {
        Channel::Loop(LoopChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 60_000,
            configurations: vec![configuration("probe")],
            timeout_ms: Some(120_000),
            max_model_calls: Some(3),
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|content: &str| Ok(json!(content))),
            advance: Arc::new(|_state, _context| Box::pin(async { Ok(()) })),
            read_output: Some(Arc::new(
                |output: &Value, _state: &Value| Ok(output.clone()),
            )),
            delegation: None,
        })
    }

    use serde_json::Value;

    #[test]
    fn kinds_expose_their_own_declaration_fields() {
        let generation = generation();
        assert_eq!(
            (generation.kind(), generation.is_interactive()),
            ("generation", false)
        );
        assert_eq!(generation.max_queued_inputs(), None);
        assert!(!generation.is_flow());
        assert!(generation.flow().is_none());
        let interactive = interactive();
        assert_eq!(
            (interactive.kind(), interactive.is_interactive()),
            ("interactive", true)
        );
        assert_eq!(interactive.max_queued_inputs(), Some(2));
        assert!(interactive.read_output().is_none());
        let workflow = workflow();
        assert_eq!(
            (workflow.kind(), workflow.is_workflow()),
            ("workflow", true)
        );
        assert!(!workflow.is_interactive() && !workflow.is_loop());
        assert!(workflow.is_flow());
        assert_eq!((workflow.model(), workflow.timeout_ms()), (None, None));
        assert_eq!(workflow.tool_names(), &[] as &[String]);
        assert!(workflow.workflow().is_some() && workflow.loop_channel().is_none());
        assert!(workflow.read_output().is_none());
        assert!(workflow.flow().is_some());
    }

    /// loop 与 workflow 走同一批流程访问器,间隔与单轮期限只在声明里多出来。
    #[test]
    fn a_loop_channel_reads_like_a_flow_and_keeps_its_interval() {
        let looped = looped();
        assert_eq!(looped.kind(), "loop");
        assert!(looped.is_flow() && looped.is_loop());
        assert!(!looped.is_interactive() && !looped.is_workflow());
        assert_eq!(
            (
                looped.model(),
                looped.instructions(),
                looped.max_output_tokens()
            ),
            (None, "", None)
        );
        assert_eq!(
            (
                looped.timeout_ms(),
                looped.max_model_calls(),
                looped.max_tool_calls()
            ),
            (Some(120_000), Some(3), None)
        );
        assert_eq!(looped.max_queued_inputs(), None);
        assert_eq!(looped.tool_names(), &[] as &[String]);
        assert!(looped.delegation().is_none());
        assert!(looped.workflow().is_none());
        // 声明了委派的 loop:统一访问器与流程投影都读得到同一份声明。
        let declared = Channel::Loop(LoopChannel {
            configuration: None,
            configuration_declaration: Default::default(),
            delegation: Some(crate::definitions::Delegation {
                max_generation: 2,
                max_children: 4,
                targets: Vec::new(),
            }),
            ..LoopChannel {
                recall: None,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "tick".into(),
                version: "1".into(),
                interval_ms: 60_000,
                configurations: vec![configuration("probe")],
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial: Arc::new(|content: &str| Ok(json!(content))),
                advance: Arc::new(|_state, _context| Box::pin(async { Ok(()) })),
                read_output: None,
                delegation: None,
            }
        });
        assert_eq!(declared.delegation().unwrap().max_children, 4);
        assert!(declared.delegation().unwrap().target("nope").is_none());
        assert_eq!(
            declared
                .flow()
                .unwrap()
                .delegation
                .as_ref()
                .unwrap()
                .max_generation,
            2
        );
        assert_eq!(looped.loop_channel().unwrap().interval_ms, 60_000);
        // 投影带着同样的配置、限额与 read_output,不冒充 generation 的输出校验。
        let flow = looped.flow().unwrap();
        assert_eq!(
            (
                flow.kind(),
                flow.name.as_str(),
                flow.max_model_calls,
                flow.max_tool_calls
            ),
            ("workflow", "tick", Some(3), None)
        );
        assert_eq!(flow.configurations.len(), 1);
        assert!(flow.read_output.is_some());
        assert!(looped.read_output().is_none());
    }

    #[test]
    fn assembly_validation_dispatches_on_kind() {
        let mut invalid = interactive();
        if let Channel::Interactive(channel) = &mut invalid {
            channel.max_queued_inputs = Some(0);
        }
        assert_eq!(
            define_channel(invalid).err().map(|error| error.code),
            Some("invalid-limits".to_owned())
        );
        let mut invalid = workflow();
        if let Channel::Workflow(channel) = &mut invalid {
            channel.configurations.clear();
        }
        assert_eq!(
            define_channel(invalid).err().map(|error| error.code),
            Some("invalid-channel".to_owned())
        );
        let mut invalid = looped();
        if let Channel::Loop(channel) = &mut invalid {
            channel.interval_ms = 0;
        }
        assert_eq!(
            define_channel(invalid).err().map(|error| error.code),
            Some("invalid-channel".to_owned())
        );
        assert!(define_channel(generation()).is_ok());
        assert!(define_channel(interactive()).is_ok());
        assert!(define_channel(workflow()).is_ok());
        assert!(define_channel(looped()).is_ok());
    }
}
