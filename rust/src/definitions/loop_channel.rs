//! 公开 loop channel 声明:固定间隔的轮次,沿用 workflow 的配置与回调。
//!
//! 一个 loop session 只接纳一条固定外部输入,之后按 `interval_ms` 的每个固定
//! 时点跑一轮流程:`initial` 把那条固定输入解析成每轮自己的状态,`advance` 在
//! workflow 上下文里推进一轮,可选 `read_output` 校验该轮输出。轮与轮之间只
//! 共享那条输入——各自拥有 submission、检查点与 conversation 树。轮次限额只约束
//! **单轮**,`max_concurrent_tools` 则约束该轮一个普通工具批;排队、插入、打断或手动压缩属于其他 channel 的声明,这里不接受,
//! 而不是静默忽略。回调类型与命名配置的冻结复用
//! [workflow_channel](workflow_channel.rs):一轮就是一条普通 workflow 输入。
//!
//! 可选 `delegation` 声明与 workflow 同形、同一份 `define_delegation` 校验:
//! 每轮调查因此是该委派树第 0 代父级(协调工具注入、创建/观察等待/ask、
//! join 闸门、停止/失败/恢复的子树级联收束),运行链就是 loop 轮经过的同一
//! 条 workflow 执行路径,不另起一套。

use serde_json::Value;

use super::channel::RecallDeclaration;
use super::delegation::{Delegation, define_delegation};
use super::generation_channel::valid_name;
use super::provider::{SAFE_INTEGER, valid_max_concurrent_tools};
use super::workflow_channel::{
    Advance, Initial, Progress, ValidateOutput, WorkflowChannel, WorkflowConfiguration,
    freeze_configurations, valid_limit,
};
use crate::errors::{Error, Result};

/// 一份已冻结的固定间隔 loop channel 声明。
#[derive(Clone)]
pub struct LoopChannel {
    pub name: String,
    pub version: String,
    /// 相邻两个固定时点之间的间隔(毫秒):调度时点 = 锚点 + 整数倍间隔。
    pub interval_ms: u64,
    /// 命名配置:装配时逐个解析 provider、模型条目与用户工具。
    pub configurations: Vec<WorkflowConfiguration>,
    /// 单轮期限(毫秒),从该轮接纳起算;缺省不设期限。
    pub timeout_ms: Option<u64>,
    /// 一轮调查的模型轮次上限;缺省不限。
    pub max_model_calls: Option<u64>,
    /// 一轮调查的工具调用上限;缺省不限。
    pub max_tool_calls: Option<u64>,
    /// 一个普通工具批的并发上限;缺省时有效值为 1。
    pub max_concurrent_tools: Option<u64>,
    pub initial: Initial,
    /// 可选同步业务投影;每轮沿用同一声明,装配不求值。
    pub progress: Option<Progress>,
    pub advance: Advance,
    pub read_output: Option<ValidateOutput>,
    /// 委派声明;与 workflow/interactive 的 `delegation` 同形、同一套校验规则。
    /// 声明后每轮调查是该树第 0 代父级(见模块头)。
    pub delegation: Option<Delegation>,
    /// 公开配置面声明;`None` 表示本 channel 不开放配置。
    ///
    /// 装配时冻结成 `{options, values}` 快照(`None` 保持 `None`),随后写进
    /// session 初始化记录;私有指令正文与目录不留在快照里。
    pub configuration: Option<Value>,
    /// 公开配置面声明的原始副本;装配按有效工具面重建公开面时读取。
    ///
    /// 与 workflow 同一条路径:一轮 loop 就是一条普通 workflow 输入,省略
    /// `tools` 的命名配置同样要等装配才知道继承面。
    pub configuration_declaration: super::configuration::ConfigurationDeclaration,
    /// 声明期捕获的 skills 目录与 `ids` 是否省略。公开快照与 Debug 都不含目录。
    pub knowledge: super::configuration::KnowledgeCapture,
    /// 可选已压缩历史召回策略;缺省与 `{ synthesis: false }` 均冻结为仅原文证据。
    pub recall: Option<RecallDeclaration>,
}

impl LoopChannel {
    pub fn kind(&self) -> &'static str {
        "loop"
    }

    /// 按名字取一个命名配置。
    pub fn configuration(&self, name: &str) -> Option<&WorkflowConfiguration> {
        self.configurations
            .iter()
            .find(|configuration| configuration.name == name)
    }

    /// 固定间隔的整数毫秒形态:调度算术与持久记录用它,声明字段保持 u64。
    pub fn interval(&self) -> i64 {
        self.interval_ms as i64
    }

    /// 投影成执行链需要的流程声明(见 [`Channel::flow`])。
    ///
    /// 一轮 loop 就是一条普通 workflow 输入,所以执行链读这份投影而不再接受第二
    /// 套接口。间隔与单轮期限不在里面:它们是调度事实,归 session 侧的 loop 协调。
    /// 委派声明跟进去:轮调查与 workflow 调查经同一条执行链读同一份绑定。
    pub(crate) fn as_workflow(&self) -> WorkflowChannel {
        WorkflowChannel {
            name: self.name.clone(),
            version: self.version.clone(),
            configurations: self.configurations.clone(),
            max_model_calls: self.max_model_calls,
            max_tool_calls: self.max_tool_calls,
            max_concurrent_tools: self.max_concurrent_tools,
            initial: self.initial.clone(),
            progress: self.progress.clone(),
            advance: self.advance.clone(),
            read_output: self.read_output.clone(),
            delegation: self.delegation.clone(),
            configuration: self.configuration.clone(),
            configuration_declaration: self.configuration_declaration.clone(),
            knowledge: self.knowledge.clone(),
            recall: self.recall,
            timeout_ms: None,
        }
    }
}

impl std::fmt::Debug for LoopChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoopChannel")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("interval_ms", &self.interval_ms)
            .field("configurations", &self.configurations)
            .field("timeout_ms", &self.timeout_ms)
            .field("max_concurrent_tools", &self.max_concurrent_tools)
            .field("delegation", &self.delegation)
            .field("progress", &self.progress.is_some())
            .field("read_output", &self.read_output.is_some())
            .field("configuration", &self.configuration)
            .finish_non_exhaustive()
    }
}

/// 校验并冻结一份 loop channel 声明。
pub fn define_loop_channel(mut channel: LoopChannel) -> Result<LoopChannel> {
    if !valid_name(&channel.name) {
        return Err(Error::new("invalid-channel-id", 400));
    }
    if channel.version.is_empty() {
        return Err(invalid());
    }
    // 间隔必须是正的安全整数:0 构不成节拍,超过安全整数已不可精确计时。
    if channel.interval_ms == 0 || channel.interval_ms > SAFE_INTEGER {
        return Err(invalid());
    }
    // 委派声明先于命名配置冻结:与 workflow 取同一份固定次序(它只影响"同时
    // 有两处错误"时报出的 code)。规则复用 workflow/interactive 共用的那一份
    // `define_delegation`,不在此复制目标形状规则。
    if let Some(declared) = channel.delegation.take() {
        channel.delegation = Some(define_delegation(declared)?);
    }
    freeze_configurations(&mut channel.configurations)?;
    if !valid_limit(channel.timeout_ms)
        || !valid_limit(channel.max_model_calls)
        || !valid_limit(channel.max_tool_calls)
        || !valid_max_concurrent_tools(channel.max_concurrent_tools)
    {
        return Err(Error::new("invalid-limits", 400));
    }
    let declaration = channel.configuration.take();
    super::configuration::adopt_knowledge(&mut channel.knowledge, declaration.as_ref());
    channel
        .configuration_declaration
        .adopt(declaration.as_ref());
    channel.configuration = super::configuration::freeze_surface(
        &super::Channel::Loop(channel.clone()),
        declaration,
        None,
    )?;
    Ok(channel)
}

fn invalid() -> Error {
    Error::new("invalid-channel", 400)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, json};

    use super::{Delegation, LoopChannel, define_loop_channel};
    use crate::definitions::{Advance, Initial, ValidateOutput, WorkflowConfiguration};

    fn initial() -> Initial {
        Arc::new(|content: &str| Ok(json!({"content": content})))
    }

    fn advance() -> Advance {
        Arc::new(|_state, _context| Box::pin(async { Ok(()) }))
    }

    fn configuration(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }
    }

    fn channel(configurations: Vec<WorkflowConfiguration>) -> LoopChannel {
        LoopChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: initial(),
            advance: advance(),
            read_output: None,
            delegation: None,
        }
    }

    fn error(declared: LoopChannel) -> String {
        define_loop_channel(declared).unwrap_err().code
    }

    #[test]
    fn a_interval_is_a_positive_safe_integer() {
        let good = channel(vec![configuration("probe")]);
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                interval_ms: 0,
                ..good.clone()
            }),
            "invalid-channel"
        );
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                interval_ms: SAFE + 1,
                ..good
            }),
            "invalid-channel"
        );
    }

    const SAFE: u64 = 9_007_199_254_740_991;

    #[test]
    fn rejects_malformed_declarations() {
        assert_eq!(error(channel(Vec::new())), "invalid-channel");
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                version: String::new(),
                ..channel(vec![configuration("probe")])
            }),
            "invalid-channel"
        );
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                name: "-tick".into(),
                ..channel(vec![configuration("probe")])
            }),
            "invalid-channel-id"
        );
        assert_eq!(
            error(channel(vec![
                configuration("probe"),
                configuration("probe")
            ])),
            "invalid-channel"
        );
        assert_eq!(
            error(channel(vec![configuration("bad name")])),
            "invalid-channel"
        );
        let bad_model = WorkflowConfiguration {
            model: "prov".into(),
            ..configuration("probe")
        };
        assert_eq!(error(channel(vec![bad_model])), "invalid-model");
    }

    #[test]
    fn round_limits_are_positive_safe_integers_or_absent() {
        let good = channel(vec![configuration("probe")]);
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                timeout_ms: Some(0),
                ..good.clone()
            }),
            "invalid-limits"
        );
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                max_model_calls: Some(0),
                ..good.clone()
            }),
            "invalid-limits"
        );
        assert_eq!(
            error(LoopChannel {
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                max_tool_calls: Some(0),
                ..good
            }),
            "invalid-limits"
        );
    }

    #[test]
    fn accepts_a_complete_declaration() {
        let read_output: ValidateOutput =
            Arc::new(|output: &Value, _state: &Value| Ok(output.clone()));
        let defined = define_loop_channel(LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            timeout_ms: Some(120_000),
            max_model_calls: Some(3),
            max_tool_calls: Some(9),
            read_output: Some(read_output),
            ..channel(vec![configuration("probe"), configuration("ask")])
        })
        .unwrap();
        assert_eq!(defined.kind(), "loop");
        assert_eq!(
            (defined.interval_ms, defined.interval()),
            (3_600_000, 3_600_000)
        );
        assert_eq!(defined.configuration("ask").unwrap().model, "prov/text");
        assert!(defined.configuration("nope").is_none());
        assert_eq!(
            (
                defined.max_model_calls,
                defined.max_tool_calls,
                defined.timeout_ms
            ),
            (Some(3), Some(9), Some(120_000))
        );
        assert_eq!(
            (defined.initial)("daily").unwrap(),
            json!({"content": "daily"})
        );
        assert!(defined.read_output.is_some());
    }

    /// 一个带 `end` schema 的配置:委派目标必须能按 end 候选完成。
    fn target(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            end: Some(json!({"type": "object"})),
            ..configuration(name)
        }
    }

    /// 委派声明与 workflow 共用同一份 parser 与错误语义;投影带同一份声明。
    #[test]
    fn delegation_shares_the_workflow_parser_and_projection() {
        // 未声明:合法,投影也是 None。
        let bare = define_loop_channel(channel(vec![configuration("probe")])).unwrap();
        assert!(bare.delegation.is_none());
        assert!(bare.as_workflow().delegation.is_none());

        // 上限非法:与 workflow 同码 `invalid-delegation`。
        let bad_bounds = LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            delegation: Some(Delegation {
                max_children: 0,
                ..Delegation::default()
            }),
            ..channel(vec![configuration("probe")])
        };
        assert_eq!(
            define_loop_channel(bad_bounds).unwrap_err().code,
            "invalid-delegation"
        );
        // 目标缺 `end` schema 与名字非法同样是 `invalid-delegation`(同一份规则)。
        let no_end = LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            delegation: Some(Delegation {
                targets: vec![WorkflowConfiguration {
                    end: None,
                    ..target("helper")
                }],
                ..Delegation::default()
            }),
            ..channel(vec![configuration("probe")])
        };
        assert_eq!(
            define_loop_channel(no_end).unwrap_err().code,
            "invalid-delegation"
        );
        let bad_name = LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            delegation: Some(Delegation {
                max_children: 1,
                targets: vec![target("bad name")],
                ..Delegation::default()
            }),
            ..channel(vec![configuration("probe")])
        };
        assert_eq!(
            define_loop_channel(bad_name).unwrap_err().code,
            "invalid-delegation"
        );

        // 合法声明被保存,`as_workflow` 投影带着同一份声明。
        let defined = define_loop_channel(LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            delegation: Some(Delegation {
                max_generation: 2,
                max_children: 4,
                targets: vec![target("helper")],
            }),
            ..channel(vec![configuration("probe")])
        })
        .unwrap();
        let declared = defined.delegation.as_ref().unwrap();
        assert_eq!((declared.max_generation, declared.max_children), (2, 4));
        assert_eq!(declared.target("helper").unwrap().model, "prov/text");
        assert_eq!(
            defined
                .as_workflow()
                .delegation
                .as_ref()
                .unwrap()
                .targets
                .len(),
            1
        );
    }
}
