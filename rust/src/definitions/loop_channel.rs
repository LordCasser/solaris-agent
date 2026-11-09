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
//! 跨语言偏离:Python/TS 的 loop 声明还带 `delegation`(它们的调查已接委派父方)。
//! Rust 侧委派的运行语义目前只挂在 interactive 上,`WorkflowChannel` 也没有该
//! 字段,所以这里不先加一个"声明可写而运行语义不完整"的公开面;补齐归后续
//! F7b 同构任务(workflow/loop 调查作为委派父方的级联闭合与恢复收养)。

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
    /// 委派声明也不在里面:loop 至今不声明 `delegation`(见模块头的偏离记录)。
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
            delegation: None,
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
            .field("progress", &self.progress.is_some())
            .field("read_output", &self.read_output.is_some())
            .finish_non_exhaustive()
    }
}

/// 校验并冻结一份 loop channel 声明。
pub fn define_loop_channel(channel: LoopChannel) -> Result<LoopChannel> {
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
    freeze_configurations(&channel.configurations)?;
    if !valid_limit(channel.timeout_ms)
        || !valid_limit(channel.max_model_calls)
        || !valid_limit(channel.max_tool_calls)
        || !valid_max_concurrent_tools(channel.max_concurrent_tools)
    {
        return Err(Error::new("invalid-limits", 400));
    }
    Ok(channel)
}

fn invalid() -> Error {
    Error::new("invalid-channel", 400)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, json};

    use super::{LoopChannel, define_loop_channel};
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
                interval_ms: 0,
                ..good.clone()
            }),
            "invalid-channel"
        );
        assert_eq!(
            error(LoopChannel {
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
                version: String::new(),
                ..channel(vec![configuration("probe")])
            }),
            "invalid-channel"
        );
        assert_eq!(
            error(LoopChannel {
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
                timeout_ms: Some(0),
                ..good.clone()
            }),
            "invalid-limits"
        );
        assert_eq!(
            error(LoopChannel {
                max_model_calls: Some(0),
                ..good.clone()
            }),
            "invalid-limits"
        );
        assert_eq!(
            error(LoopChannel {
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
}
