//! 单 session 的写入协调与生命周期:唯一接纳/提交边界。
//!
//! session 不拥有模型协议、工具实现或网络连接;授权与远端调用在提交锁外
//! 等待。已实现 generation 的 create/submit/wait/view、interactive 的主
//! conversation 与 followUp 队列、工具调用记录收养(F5)、workflow 的检查点
//! 输入与显式 rewind 续行、隔离调查协调、loop 的固定节拍调度与每轮接纳(F8)、冷重放恢复
//! (`restore`)、显式收尾(`recover`)、停止与取消(`cancel`)、期限、blocked
//! 检查点与关闭收尾。

use crate::definitions::Channel;

/// 宿主在 interactive followUp 接纳时提供的已认证提交者。
///
/// 两个字段都是公开字符串。空字符串由接纳入口拒绝（`invalid-submitter`），
/// 不在构造时裁剪或设防。它不是会话 principal，也不进入公开投影。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Submitter {
    pub namespace: String,
    pub id: String,
}

/// interactive 主对话的输入投递模式。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubmitMode {
    #[default]
    FollowUp,
    Steer,
    Interrupt,
}

/// 业务输入接纳选项;已接纳的 `request_id` 按全 session 幂等返回原句柄。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubmitOptions<'a> {
    pub branch_id: Option<&'a str>,
    pub turn_id: Option<&'a str>,
    pub mode: Option<SubmitMode>,
    pub submitter: Option<Submitter>,
}

mod activity;
mod admission;
mod branch;
mod branch_view;
mod configuration;
mod context;
mod continuation;
mod driver;
mod fact_read;
mod facts;
mod handle;
pub(crate) mod history;
mod input_list;
mod inputs;
mod interactive;
mod r#loop;
mod read;
mod rebind;
pub(crate) mod recall;
mod recall_resume;
mod request_material;
mod response;
mod selection;
pub(crate) mod skills;
mod state;
mod steer;
mod stop;
mod submission;
pub(crate) mod summary_resume;
pub(crate) mod timeline_commit;
mod tool_value;
mod usage;
mod watch;
mod workflow;

pub use activity::ActivityQuery;
pub(crate) use configuration::BoundModel;
pub use facts::ToolFactsQuery;
pub use handle::{Authorize, Decision, ResolveCredential, Session};
pub(crate) use handle::{
    DelegationBinding, ResolvedConfiguration, SessionParts, investigation_usage_of,
};
pub(crate) use history::ContextHistory;
pub use history::MessageQuery;
pub use input_list::InputQuery;
pub(crate) use read::open_work_of;
pub(crate) use rebind::expected_head_of;
pub(crate) use state::TERMINAL;
pub(crate) use state::{
    CHILD_PREFIX, ChildState, Finalize, INBOX_PREFIX, OPEN_TURNS, SessionState, Target,
};
pub use stop::{CancelOptions, CancelScope, QueueChoice};
pub use submission::Submission;
pub use tool_value::ToolValueQuery;
pub use usage::UsageQuery;
pub use watch::{WatchQuery, WatchStream};

/// 把一次动作交给宿主授权回调:拒绝是 `forbidden` 403,当前无法确认是
/// `authorization-unavailable` 503(调用方应停而不败,不当作失败)。
///
/// `session_id` 为 `None` 表示不含单 session 身份的入口(如授权列举),授权
/// 描述里的 `sessionId` 因此是 null;列表的逐项裁决仍带各自 sessionId。
pub(crate) fn require_authority(
    authorize: &Authorize,
    action: &str,
    channel: &str,
    session_id: Option<&str>,
    principal: &serde_json::Value,
) -> crate::errors::Result<()> {
    let access = serde_json::json!({
        "action": action,
        "channel": channel,
        "sessionId": session_id,
        "principal": principal,
    });
    decide(authorize, &access)
}

/// 把已组好的访问描述交给宿主回调,映射成同一条三态合同。
///
/// 需要额外定位字段(如 `model`/`sources`/`tool`)的入口自己组装描述,再走
/// 这一个裁决出口,避免三态映射在每一处被复制。
pub(crate) fn decide(
    authorize: &Authorize,
    access: &serde_json::Value,
) -> crate::errors::Result<()> {
    use crate::errors::Error;
    match authorize(access) {
        Decision::Allow => Ok(()),
        Decision::Deny => Err(Error::new("forbidden", 403)),
        Decision::Unknown => Err(Error::new("authorization-unavailable", 503)),
    }
}

/// 一个 session 的 channel kind:接纳语义、终态采用与定时器归属按它分派。
///
/// 建立 session 时由 [`Channel`] 映射一次,之后不再读声明。`Workflow` 与
/// `Loop` 同属"检查点驱动的流程 kind"([`SessionKind::is_flow`]):一轮 loop
/// 就是一条普通 workflow 输入,只有 loop 额外带一条调度记录与那一个定时器。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SessionKind {
    Generation,
    Interactive,
    Workflow,
    Loop,
}

impl SessionKind {
    pub(crate) fn of(channel: &Channel) -> Self {
        match channel {
            Channel::Generation(_) => Self::Generation,
            Channel::Interactive(_) => Self::Interactive,
            Channel::Workflow(_) => Self::Workflow,
            Channel::Loop(_) => Self::Loop,
        }
    }

    /// 输入带自己的检查点与隔离调查,不持主 conversation。
    pub(crate) fn is_flow(self) -> bool {
        matches!(self, Self::Workflow | Self::Loop)
    }

    /// 本 kind 名下采样的执行归属取值。
    ///
    /// generation 与 interactive 各自一种,workflow 的采样(直接请求与调查轮次)
    /// 统一记为 `investigation`,loop 的一轮记为 `loop-round`。委派 child 的
    /// 采样在 `child-` 前缀下复用同一组取值(见 `client_origin`)。
    pub(crate) fn origin(self) -> &'static str {
        match self {
            Self::Generation => "generation",
            Self::Interactive => "interactive-turn",
            Self::Workflow => "investigation",
            Self::Loop => "loop-round",
        }
    }
}

/// 构造一条日志变更;接纳、执行与停止路径共用同一形状。
pub(crate) use state::{change, deadline_of, turn_id};

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use std::sync::Arc;

    use super::SessionKind;
    use crate::definitions::{
        Advance, Channel, GenerationChannel, Initial, InteractiveChannel, LoopChannel,
        WorkflowChannel, WorkflowConfiguration,
    };

    fn configuration(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }
    }

    fn callbacks() -> (Initial, Advance) {
        let initial: Initial = Arc::new(|content: &str| Ok(json!(content)));
        let advance: Advance =
            Arc::new(|_state: Value, _context: crate::WorkflowContext| Box::pin(async { Ok(()) }));
        (initial, advance)
    }

    #[test]
    fn the_kind_comes_from_the_channel_declaration() {
        let (initial, advance) = callbacks();
        let generation = Channel::Generation(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "x".into(),
            ..Default::default()
        });
        let interactive = Channel::Interactive(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "x".into(),
            ..Default::default()
        });
        let workflow = Channel::Workflow(WorkflowChannel {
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
            initial: initial.clone(),
            advance: advance.clone(),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        });
        let looped = Channel::Loop(LoopChannel {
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
            initial,
            advance,
            read_output: None,
            delegation: None,
        });
        assert_eq!(SessionKind::of(&generation), SessionKind::Generation);
        assert_eq!(SessionKind::of(&interactive), SessionKind::Interactive);
        assert_eq!(SessionKind::of(&workflow), SessionKind::Workflow);
        assert_eq!(SessionKind::of(&looped), SessionKind::Loop);
        assert!(SessionKind::Workflow.is_flow() && SessionKind::Loop.is_flow());
        assert!(!SessionKind::Generation.is_flow() && !SessionKind::Interactive.is_flow());
    }
}
