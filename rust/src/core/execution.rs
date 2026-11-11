//! 执行策略:把一条已接纳输入推进到已持久化终态。
//!
//! generation 直接采样并在一次 attempt 后收尾;interactive 把输入纳入持续
//! 主 conversation,由 [interactive](interactive.rs) 组装历史并在终态批次里
//! 交回 assistant 消息;workflow 由 [workflow](workflow.rs) 按检查点调用宿主
//! `advance`;loop 由 [loop](loop/README.md) 把每一个定时轮交给同一条 workflow
//! 执行链。它们共享同一段请求冻结与派发逻辑:channel 差异只在消息来源、采样
//! 身份与采用方式,不在模型交互本身。策略不持有会话事实,提交边界仍在 session。

mod compaction;
mod generation;
mod interactive;
mod r#loop;
pub(crate) mod qualification;
pub(crate) mod tree_quota;
mod workflow;

pub(crate) use compaction::{
    Overflow, Resumed, compact_before_dispatch, continuations, recover_overflow,
    resume_interrupted, unfinished,
};
pub(crate) use generation::run_generation;
pub(crate) use interactive::run_turn;
pub(crate) use r#loop::run_loop;
pub use workflow::WorkflowContext;
pub(crate) use workflow::run_workflow;

use std::sync::Arc;

use serde_json::{Value, json};

use crate::core::model::{Attribution, Purpose, Sampling, build_request, run_attempt};
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, Target};
use crate::util::expired;

/// 一次派发的结果:协议 result 事件,或等待点观察到的协作取消。
///
/// 协作取消表示停止决定或关闭已经生效:调用方停止消费,且不做任何收尾写入
/// (迟到结果受已收尾守卫约束)。
pub(crate) enum Dispatch {
    Result(Value),
    Cancelled,
}

/// channel 级采样身份:模型键、输出上限与目录绑定。
///
/// 只服务 generation 与 interactive;workflow 的采样身份来自它的命名配置。
pub(crate) fn channel_sampling(session: &Session) -> Result<Sampling<'_>> {
    let channel = session.channel();
    let model = channel
        .model()
        .ok_or_else(|| Error::new("invalid-channel", 500))?;
    Ok(Sampling {
        model,
        max_output_tokens: channel.max_output_tokens(),
        entry: session.model_entry(),
        provider: session.provider(),
    })
}

/// 一次采样发生在哪里:决定执行类取值与 `owner` 的收窄程度。
#[derive(Clone, Copy)]
pub(crate) enum Carrier<'a> {
    /// 任何 conversation 之外:generation 输入与 workflow 的阶段请求。
    Direct,
    /// 一条 conversation 内:`turn` 是该对话自己的 turn,主 conversation 空闲时
    /// 为 `None`(ask 沿发送方的当前 turn 采样)。
    Conversation(Target<'a>, Option<&'a str>),
}

/// 一次采样的执行归属。
///
/// 执行类(`origin`)由发起方决定:直接采样与 conversation 内采样都取本 session
/// kind 的取值(workflow 阶段与调查轮都是 `investigation`,loop 轮是 `loop-round`);
/// 委派 child 自身份发起的采样记 `child-<channel kind>`,因为 child 借发起输入的
/// session 运行,只有这个前缀能区分"后代自己发起的"。`owner` 是发起该请求的业务
/// 输入,只有真的在某条 conversation 里采样时才附带它的 turn 与记录键——直接采样
/// 没有这两项,不得凭空合成。
pub(crate) fn attribution(
    session: &Session,
    carrier: Carrier<'_>,
    request_id: &str,
    purpose: Purpose,
) -> Attribution {
    let kind = session.kind();
    let origin = match carrier {
        Carrier::Direct | Carrier::Conversation(Target::Main | Target::Investigation(_), _) => {
            kind.origin().to_owned()
        }
        Carrier::Conversation(Target::Child(_), _) => {
            format!("child-{}", session.channel().kind())
        }
    };
    let mut owner = json!({"submissionId": request_id});
    if let Carrier::Conversation(target, turn) = carrier {
        if let Some(turn) = turn {
            owner["turnId"] = json!(turn);
        }
        owner["conversationKey"] = json!(target.record_id());
    }
    Attribution {
        origin,
        purpose,
        owner,
    }
}

/// 冻结请求、记录它、检查执行授权并取凭证,返回请求引用、记录与密钥。
///
/// `specs` 是本次请求的有效工具 schema:非空时冻结进请求记录,模型伪调
/// 未提供的工具不得执行。`history_source` 借用调用方实际读取的固定 History
/// 坐标,有值时与 payload 在首批一起保存,不重取 Session 历史。
/// `attribution` 是本次采样的执行归属(见 [`attribution`])。服务侧失败与到期竞争时期限优先于撤权与授权
/// 不明:这些失败一旦发生在本输入已到期之后,统一按 `deadline` 结算。
/// 派发前再检查一次期限,到期不发。
pub(crate) fn prepare(
    session: &Arc<Session>,
    sampling: Sampling<'_>,
    messages: &[Value],
    history_source: Option<&Value>,
    specs: &[Value],
    sources: &[String],
    attribution: Attribution,
    deadline: Option<&str>,
) -> Result<Option<(String, Value, String)>> {
    prepare_qualified(
        session,
        sampling,
        messages,
        history_source,
        specs,
        sources,
        attribution,
        deadline,
        None,
    )
}

pub(crate) fn prepare_qualified(
    session: &Arc<Session>,
    sampling: Sampling<'_>,
    messages: &[Value],
    history_source: Option<&Value>,
    specs: &[Value],
    sources: &[String],
    attribution: Attribution,
    deadline: Option<&'_ str>,
    qualification: Option<&dyn qualification::Qualification>,
) -> Result<Option<(String, Value, String)>> {
    qualification::check(session, qualification)?;
    let bounded = |error| expiry_first(deadline, error);
    let (reference, mut request) = build_request(sampling, messages, specs, attribution);
    if let Some(history_source) = history_source {
        request["historySource"] = history_source.clone();
    }
    // 输入已固定的 `skill:<id>` 来源随同一份 payload 冻结:派发不再读当前层。
    if !sources.is_empty() {
        request["sources"] = json!(sources);
    }
    let submission_id = request["owner"]["submissionId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let committed = tree_quota::commit_model_changes(
        session,
        &submission_id,
        &[crate::session::change(
            format!("request:{reference}"),
            request.clone(),
        )],
        qualification,
    )
    .map_err(bounded)?;
    if committed != tree_quota::ModelFreeze::Committed {
        return Ok(None);
    }
    session.check("execute").map_err(bounded)?;
    qualification::check(session, qualification)?;
    let secret = session
        .resolve_secret_for(sampling.provider)
        .map_err(bounded)?;
    qualification::check(session, qualification)?;
    if expired(deadline) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;
    Ok(Some((reference, request, secret)))
}

/// 用冻结输出上限检查严格输入预算后发送一次,并以协作取消作为另一个等待点。
pub(crate) async fn dispatch(
    session: &Session,
    sampling: Sampling<'_>,
    submission: &Submission,
    reference: &str,
    number: u64,
    request: &Value,
    secret: &str,
    deadline: Option<&str>,
) -> Result<Dispatch> {
    dispatch_qualified(
        session, sampling, submission, reference, number, request, secret, deadline, None,
    )
    .await
}

pub(crate) async fn dispatch_qualified(
    session: &Session,
    sampling: Sampling<'_>,
    submission: &Submission,
    reference: &str,
    number: u64,
    request: &Value,
    secret: &str,
    deadline: Option<&'_ str>,
    qualification: Option<&dyn qualification::Qualification>,
) -> Result<Dispatch> {
    qualification::check(session, qualification)?;
    if let Some(window) = sampling.entry["contextTokens"].as_u64() {
        let output = request["maxOutputTokens"].as_u64().unwrap_or_default();
        let estimate = crate::llm::chat_completions::estimate_input_tokens(request) as u64;
        if window
            .checked_sub(output)
            .is_none_or(|budget| estimate >= budget)
        {
            return Err(Error::new("context-budget", 400));
        }
    }
    let observations = qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(&submission.request_id) {
            return Ok(None);
        }
        state.observe_attempt(reference, number).map(Some)
    })?;
    let Some(observations) = observations else {
        return Ok(Dispatch::Cancelled);
    };
    // 估算已经用过冻结请求。正文只附在这份协议副本上,不回写、不计入 E。
    let outbound = crate::core::model::skill_text::outbound(session, request)?;
    let attempt = run_attempt(
        session.protocol().as_ref(),
        sampling.provider,
        outbound.as_ref(),
        secret,
        deadline,
        observations,
    );
    tokio::pin!(attempt);
    tokio::select! {
        biased;
        () = qualification::cancelled(qualification) => Ok(Dispatch::Cancelled),
        () = submission.cancelled() => Ok(Dispatch::Cancelled),
        outcome = &mut attempt => outcome.map(Dispatch::Result),
    }
}

/// 服务侧失败与到期竞争时,期限优先于撤权与授权不明。
pub(crate) fn expiry_first(deadline: Option<&str>, error: Error) -> Error {
    if expired(deadline) {
        Error::deadline()
    } else {
        error
    }
}

/// 纯文本完成合同并读出正文。
///
/// generation 与未声明工具的 interactive 都只接受文本完成:截断或工具调用都
/// 不是可交付结果;声明了工具的 interactive 在调用方先分流工具批。
pub(crate) fn stop_text(result: &Value) -> Result<String> {
    if result["stop"] == "length" {
        return Err(Error::new("truncated-output", 400));
    }
    let tool_calls = result["toolCalls"]
        .as_array()
        .is_some_and(|calls| !calls.is_empty());
    if result["stop"] != "stop" || tool_calls {
        return Err(Error::new("unexpected-tool-call", 400));
    }
    Ok(result["text"].as_str().unwrap_or_default().to_owned())
}
